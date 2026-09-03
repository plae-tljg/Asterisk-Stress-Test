#!/usr/bin/env python3

"""
高并发FastAGI服务器 - 支持160+并发呼叫 (RabbitMQ版本)
使用线程池处理并发连接，支持大量同时呼叫
音频文件从CSV文件读取，数据库操作通过RabbitMQ异步处理
"""

import socket, sys, time, threading, logging, signal, csv, os, json
from concurrent.futures import ThreadPoolExecutor
from asterisk.agi import AGI
from datetime import datetime
import pika
import uuid

# 导入自定义模块
from src.utils.call_tracker import CallTracker, ConnectionStats
from src.utils.config import get_audio_config, get_logging_config, get_agi_config, NUM_SOCKET_LISTEN, MAX_WORKERS_AGI
from src.utils.logging_manager import initialize_logging_manager, cleanup_logging_manager

# 配置日志
logging_config = get_logging_config()

# 设置过滤的日志系统（完整日志到文件，警告/错误到控制台）
from src.utils.console_logging import setup_filtered_logging

# 设置过滤的日志记录 - 控制台只显示警告和错误，但文件记录所有级别
log_handlers = setup_filtered_logging(
    f"{logging_config['log_directory']}/{logging_config['log_file']}",
    "DEBUG"  # 文件记录所有级别，控制台处理器会过滤为WARNING及以上
)

logger = logging.getLogger(__name__)

# 初始化日志管理器
logging_manager = initialize_logging_manager(logging_config['log_directory'])

MAX_WORKERS = MAX_WORKERS_AGI

# 全局统计对象
stats = ConnectionStats()
call_tracker = CallTracker()

# 获取AGI配置
agi_config = get_agi_config()

# RabbitMQ配置
RABBITMQ_HOST = 'localhost'
RABBITMQ_PORT = 5672
RABBITMQ_USER = 'guest'
RABBITMQ_PASSWORD = 'guest'
RABBITMQ_VHOST = '/'
RABBITMQ_QUEUE = 'fastagi_db_operations'

class RabbitMQPublisher:
    """RabbitMQ消息发布器"""
    
    def __init__(self):
        self.connection = None
        self.channel = None
        self._connect()
    
    def _connect(self):
        """连接到RabbitMQ"""
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
            parameters = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                virtual_host=RABBITMQ_VHOST,
                credentials=credentials
            )
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            # 声明队列
            self.channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
            logger.info("RabbitMQ连接成功")
            
        except Exception as e:
            logger.error(f"RabbitMQ连接失败: {e}")
            self.connection = None
            self.channel = None
    
    def publish_message(self, message_type, data):
        """发布消息到RabbitMQ"""
        if not self.channel:
            logger.error("RabbitMQ未连接，无法发送消息")
            return False
        
        try:
            message = {
                'id': str(uuid.uuid4()),
                'timestamp': datetime.now().isoformat(),
                'type': message_type,
                'data': data
            }
            
            self.channel.basic_publish(
                exchange='',
                routing_key=RABBITMQ_QUEUE,
                body=json.dumps(message, ensure_ascii=False),
                properties=pika.BasicProperties(
                    delivery_mode=2,  # 使消息持久化
                )
            )
            
            logger.debug(f"消息已发送到RabbitMQ: {message_type}")
            return True
            
        except Exception as e:
            logger.error(f"发送消息到RabbitMQ失败: {e}")
            return False
    
    def close(self):
        """关闭连接"""
        if self.connection and not self.connection.is_closed:
            self.connection.close()

# 全局RabbitMQ发布器
rabbitmq_publisher = RabbitMQPublisher()

def agi_verbose_if_enabled(agi, message):
    """如果启用了verbose，则向Asterisk控制台输出消息. not use it since agi verbose involve communication with asterisk server, will use bandwidth"""
    if agi_config.get('enable_verbose', False):
        agi.verbose(message)

def load_audio_files_from_csv():
    """从CSV文件加载音频文件名"""
    csv_file = os.path.join(os.path.dirname(__file__), 'settings', 'audio_files.csv')
    
    try:
        with open(csv_file, 'r', encoding='utf-8') as file:
            reader = csv.reader(file)
            # 跳过标题行
            next(reader)
            # 读取音频文件名行
            audio_row = next(reader)
            return [audio.strip() for audio in audio_row if audio.strip()]
    except Exception as e:
        print(f"警告: 读取CSV文件失败: {e}")
        return ['prompt1.ulaw', 'prompt5.ulaw', 'prompt3.ulaw', 'prompt4.ulaw', 'prompt5.ulaw']

def send_call_info_to_rabbitmq(channel, unique_id, display_callerid, callerid_name, context, extension, priority, request):
    """发送呼叫信息到RabbitMQ"""
    call_data = {
        'channel': channel,
        'unique_id': unique_id,
        'callerid_num': display_callerid,
        'callerid_name': callerid_name,
        'context': context,
        'extension': extension,
        'priority': priority,
        'request': request,
        'agi_args': f"rabbitmq_call_{int(time.time())}"
    }
    
    rabbitmq_publisher.publish_message('call_start', call_data)

def send_audio_play_to_rabbitmq(channel, unique_id, display_callerid, callerid_name, round_num, audio_file, success, error=None):
    """发送音频播放信息到RabbitMQ"""
    audio_data = {
        'channel': channel,
        'unique_id': unique_id,
        'callerid_num': display_callerid,
        'callerid_name': callerid_name,
        'round': round_num,
        'audio_file': audio_file,
        'success': success,
        'error': error,
        'play_time': datetime.now().isoformat()
    }
    
    rabbitmq_publisher.publish_message('audio_play', audio_data)

def send_call_end_to_rabbitmq(channel, unique_id, call_end_time, duration):
    """发送呼叫结束信息到RabbitMQ"""
    end_data = {
        'channel': channel,
        'unique_id': unique_id,
        'call_end_time': call_end_time.isoformat(),
        'duration': duration
    }
    
    rabbitmq_publisher.publish_message('call_end', end_data)

def handle_call(agi, conn, addr):
    """处理单个来电"""
    channel = None
    individual_logger = None
    
    # 获取AGI环境信息
    channel = getattr(agi, 'env', {}).get('agi_channel', f'FastAGI-{addr[0]}-{addr[1]}')
    unique_id = getattr(agi, 'env', {}).get('agi_uniqueid', f'fastagi-{int(time.time())}')
    callerid_num = getattr(agi, 'env', {}).get('agi_callerid', 'unknown')
    callerid_name = getattr(agi, 'env', {}).get('agi_calleridname', 'unknown')
    context = getattr(agi, 'env', {}).get('agi_context', 'fastagi-concurrent')
    extension = getattr(agi, 'env', {}).get('agi_extension', '4573')
    
    # 如果callerid_num是unknown，尝试从channel中提取
    if callerid_num == 'unknown' or not callerid_num:
        import re
        # 从channel中提取数字部分 (例如: PJSIP/1111-00001bc5 -> 1111)
        match = re.search(r'/(\d+)-', channel)
        if match:
            callerid_num = match.group(1)
        else:
            # 尝试其他格式
            match = re.search(r'/(\d+)$', channel)
            if match:
                callerid_num = match.group(1)
    
    # 处理新的唯一呼叫者ID格式 (例如: 1102-001, 1102-002)
    original_callerid_num = callerid_num
    if '-' in callerid_num and callerid_num.count('-') == 1:
        # 如果呼叫者ID包含连字符，提取基础分机号用于记录
        base_ext = callerid_num.split('-')[0]
        # 保持原始呼叫者ID用于日志显示
        display_callerid = callerid_num
    else:
        base_ext = callerid_num
        display_callerid = callerid_num
    
    # 创建呼叫信息
    caller_info = {
        'channel': channel,
        'unique_id': unique_id,
        'callerid_num': display_callerid,
        'callerid_name': callerid_name,
        'context': context,
        'extension': extension,
        'base_ext': base_ext
    }
    
    # 创建个体日志记录器
    individual_logger = logging_manager.create_individual_logger(channel, caller_info)
    
    # 开始跟踪这个呼叫
    call_tracker.start_call(channel, caller_info, addr)
    
    try:
        stats.connection_started()
        call_tracker.log_event(channel, "连接开始", f"来自 {addr} 的连接已建立")
        individual_logger.log_event("连接开始", f"来自 {addr} 的连接已建立", addr=addr)
        agi_verbose_if_enabled(agi, "开始处理来电...")
        
        # 记录连接信息到日志文件（DEBUG级别，不显示在控制台）
        logger.debug(f"[{channel}] 连接开始 - 来自 {addr} 的连接已建立")
        
        # 发送呼叫信息到RabbitMQ（异步数据库操作）
        priority = getattr(agi, 'env', {}).get('agi_priority', '1')
        request = getattr(agi, 'env', {}).get('agi_request', 'fastagi_concurrent_rabbitmq.py')
        
        send_call_info_to_rabbitmq(channel, unique_id, display_callerid, callerid_name, context, extension, priority, request)
        
        call_tracker.log_event(channel, "RabbitMQ发送", "呼叫信息已发送到RabbitMQ")
        individual_logger.log_event("RabbitMQ发送", "呼叫信息已发送到RabbitMQ")
        logger.debug(f"[{channel}] 呼叫信息已发送到RabbitMQ")
        
        # 从CSV文件加载音频文件名
        audio_files = load_audio_files_from_csv()
        total_files = len(audio_files)
        
        call_tracker.log_event(channel, "音频配置", f"从CSV加载了 {total_files} 个音频文件")
        individual_logger.log_event("音频配置", f"从CSV加载了 {total_files} 个音频文件", total_files=total_files)
        logger.debug(f"[{channel}] 从CSV加载了 {total_files} 个音频文件: {audio_files}")
        
        if total_files == 0:
            agi_verbose_if_enabled(agi, "CSV文件中没有音频文件")
            call_tracker.log_error(channel, "音频文件", "CSV文件中没有音频文件")
            individual_logger.log_error("音频文件", "CSV文件中没有音频文件")
            logger.error(f"[{channel}] CSV文件中没有音频文件")
            stats.connection_completed()
            call_tracker.end_call(channel, 'failed')
            individual_logger.log_call_end('failed', reason="CSV文件中没有音频文件")
            logging_manager.remove_individual_logger(channel)
            return
        
        # 循环播放5次
        for round_num in range(5):
            call_tracker.log_event(channel, "播放轮次", f"开始第 {round_num + 1} 轮播放")
            individual_logger.log_event("播放轮次", f"开始第 {round_num + 1} 轮播放", round=round_num + 1)
            agi_verbose_if_enabled(agi, f"第 {round_num + 1} 轮播放开始...")
            logger.debug(f"[{channel}] 开始第 {round_num + 1} 轮播放")
            
            # 从CSV文件获取音频文件
            audio_file = audio_files[round_num % total_files]
            
            if audio_file:
                # 移除文件扩展名，Asterisk的stream_file只需要文件名
                audio_name = audio_file.rsplit('.', 1)[0] if '.' in audio_file else audio_file
                
                call_tracker.log_event(channel, "音频准备", f"准备播放音频文件: {audio_file} (使用名称: {audio_name})")
                individual_logger.log_event("音频准备", f"准备播放音频文件: {audio_file} (使用名称: {audio_name})", 
                                           audio_file=audio_file, audio_name=audio_name, round=round_num + 1)
                agi_verbose_if_enabled(agi, f"播放音频文件: {audio_name}")
                logger.debug(f"[{channel}] 播放音频文件: {audio_name}")
                
                # 播放音频文件
                audio_play_start_time = datetime.now()
                try:
                    result = agi.stream_file(audio_name)
                    call_tracker.log_audio_play(channel, audio_name, success=True)
                    individual_logger.log_audio_play(audio_name, success=True, round=round_num + 1)
                    agi_verbose_if_enabled(agi, f"完成播放: {audio_name}")
                    logger.debug(f"[{channel}] 完成播放: {audio_name}")
                    
                    # 发送音频播放成功信息到RabbitMQ
                    send_audio_play_to_rabbitmq(channel, unique_id, display_callerid, callerid_name, round_num + 1, audio_file, True)
                    
                except Exception as play_error:
                    call_tracker.log_audio_play(channel, audio_name, success=False, error=str(play_error))
                    individual_logger.log_audio_play(audio_name, success=False, error=str(play_error), round=round_num + 1)
                    agi_verbose_if_enabled(agi, f"播放失败: {audio_name}")
                    logger.error(f"[{channel}] 播放失败: {audio_name} - {str(play_error)}")
                    
                    # 发送音频播放失败信息到RabbitMQ
                    send_audio_play_to_rabbitmq(channel, unique_id, display_callerid, callerid_name, round_num + 1, audio_file, False, str(play_error))
                    
                    # 记录播放错误但不中断呼叫
                    individual_logger.log_error("播放错误", str(play_error))
                    continue
            else:
                call_tracker.log_error(channel, "音频文件", f"第 {round_num + 1} 轮没有音频文件")
                individual_logger.log_error("音频文件", f"第 {round_num + 1} 轮没有音频文件")
                logger.error(f"[{channel}] 第 {round_num + 1} 轮没有音频文件")
            
            # 在每次播放后等待（除了最后一次）
            if round_num < 4:  # 不是最后一轮
                delay = agi_config.get('delay_between_audio', 1)
                call_tracker.log_event(channel, "等待", f"等待 {delay} 秒后播放下一轮")
                individual_logger.log_event("等待", f"等待 {delay} 秒后播放下一轮", delay=delay)
                agi_verbose_if_enabled(agi, f"等待 {delay} 秒...")
                logger.debug(f"[{channel}] 等待 {delay} 秒...")
                time.sleep(delay)
        
        call_tracker.log_event(channel, "播放完成", "所有音频文件播放完成")
        individual_logger.log_event("播放完成", "所有音频文件播放完成")
        agi_verbose_if_enabled(agi, "所有音频文件播放完成")
        logger.debug(f"[{channel}] 所有音频文件播放完成")
        
        # 更新呼叫结束信息
        call_end_time = datetime.now()
        call_info = call_tracker.get_call_summary(channel)
        total_duration = 0  # 初始化总持续时间
        
        if call_info and 'start_time' in call_info:
            try:
                # 计算总持续时间，支持小数
                duration_seconds = (call_end_time - call_info['start_time']).total_seconds()
                total_duration = round(duration_seconds, 2)  # 保留2位小数
                logger.debug(f"[{channel}] 呼叫完成，总时长: {total_duration:.2f}秒")
                
                # 发送呼叫结束信息到RabbitMQ
                send_call_end_to_rabbitmq(channel, unique_id, call_end_time, total_duration)
                
            except (ValueError, TypeError) as e:
                call_tracker.log_error(channel, "时间计算错误", f"无法计算呼叫时长: {e}")
                individual_logger.log_error("时间计算错误", f"无法计算呼叫时长: {e}", error=str(e))
                logger.error(f"[{channel}] 时间计算错误: {e}")
        
        try:
            agi.hangup()
        except:
            pass
        
        stats.connection_completed()
        call_tracker.end_call(channel, 'completed')
        individual_logger.log_call_end('completed', duration=total_duration if call_info else 0)
            
    except Exception as e:
        if channel:
            call_tracker.log_error(channel, "处理错误", f"处理来电时发生错误: {e}")
        if individual_logger:
            individual_logger.log_error("处理错误", f"处理来电时发生错误: {e}", error=str(e))
        agi_verbose_if_enabled(agi, f"处理来电时发生错误: {e}")
        
        try:
            agi.hangup()
        except:
            pass
        
        stats.connection_failed()
        if channel:
            call_tracker.end_call(channel, 'failed')
        if individual_logger:
            individual_logger.log_call_end('failed', error=str(e))
    finally:
        # 清理资源
        try:
            if conn:
                conn.close()
            if channel:
                call_tracker.log_event(channel, "连接关闭", f"来自 {addr} 的连接已关闭")
            if individual_logger:
                individual_logger.log_event("连接关闭", f"来自 {addr} 的连接已关闭", addr=addr)
            logger.debug(f"[{channel}] 连接已关闭")
        except Exception as e:
            logger.error(f"关闭连接时发生错误: {e}")
        
        # 清理日志记录器
        if channel and individual_logger:
            logging_manager.remove_individual_logger(channel)
            logger.debug(f"[{channel}] 清理日志记录器")

def signal_handler(signum, frame):
    """信号处理器，用于优雅关闭"""
    logger.info("收到关闭信号，正在优雅关闭服务器...")
    
    # 关闭RabbitMQ连接
    rabbitmq_publisher.close()
    
    # 清理日志管理器
    cleanup_logging_manager()
    
    sys.exit(0)

def main():
    """主函数 - 启动高并发FastAGI服务器 (RabbitMQ版本)"""
    logger.info("启动高并发FastAGI服务器 (RabbitMQ版本)...")
    
    # 记录会话开始信息到新的日志管理器
    if logging_manager:
        session_info = logging_manager.get_session_info()
        logging_manager.log_main_event('info', f"FastAGI服务器启动 (RabbitMQ版本) - 会话ID: {session_info['session_id']}")
        logging_manager.log_main_event('info', f"会话日志目录: {session_info['session_log_dir']}")
    
    # 测试CSV文件加载
    audio_files = load_audio_files_from_csv()
    logger.info(f"加载的音频文件: {audio_files}")
    
    # 测试RabbitMQ连接
    if rabbitmq_publisher.connection:
        logger.info("RabbitMQ连接正常")
    else:
        logger.warning("RabbitMQ连接失败，数据库操作将被跳过")
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 创建TCP套接字
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('0.0.0.0', 4573))  # 监听所有接口，端口4573
    server_socket.listen(NUM_SOCKET_LISTEN)  # 增加监听队列大小
    
    logger.info("高并发FastAGI服务器正在监听端口4573...")
    logger.info("支持160+并发连接")
    logger.info("音频文件将从CSV文件读取")
    logger.info("数据库操作通过RabbitMQ异步处理")
    
    # 创建线程池，支持160+并发连接
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        logger.debug(f"线程池已启动，最大工作线程数: {MAX_WORKERS}")
        
        while True:
            try:
                conn, addr = server_socket.accept()
                logger.debug(f"收到来自 {addr} 的新连接")
                
                # 创建AGI对象
                agi = AGI(stdin=conn.makefile('r'), stdout=conn.makefile('w'), stderr=sys.stderr)
                
                # 提交任务到线程池
                future = executor.submit(handle_call, agi, conn, addr)
                
            except Exception as e:
                logger.error(f"服务器错误: {e}")
                break
    
    # 关闭服务器套接字
    server_socket.close()
    logger.info("服务器已关闭")

if __name__ == '__main__':
    main()
