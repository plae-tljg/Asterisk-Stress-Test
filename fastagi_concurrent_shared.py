#!/usr/bin/env python3

"""
高并发FastAGI服务器 - 共享内存版本
使用multiprocessing.Queue实现进程间数据共享
支持后台处理器批量插入数据库
"""

import socket, sys, time, threading, logging, signal, csv, os
from concurrent.futures import ThreadPoolExecutor
from asterisk.agi import AGI
from datetime import datetime

# 导入自定义模块
from src.utils.call_tracker import CallTracker, ConnectionStats
from src.utils.config import get_audio_config, get_logging_config, get_agi_config, NUM_SOCKET_LISTEN, MAX_WORKERS_AGI
from src.db.shared_memory_collector import add_call_record_shared, add_audio_play_record_shared, add_call_end_record_shared, get_collector_stats_shared

# 配置日志 - 简化版本，减少I/O开销
logging_config = get_logging_config()

# 确保日志目录存在
log_dir = logging_config['log_directory']
if not os.path.exists(log_dir):
    os.makedirs(log_dir, exist_ok=True)

# 设置简化的日志系统 - 只记录错误和警告
log_file = f"{log_dir}/fastagi_shared_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

# 配置日志 - 只记录WARNING及以上级别
logging.basicConfig(
    level=logging.WARNING,  # 只记录警告和错误
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(log_file, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

MAX_WORKERS = MAX_WORKERS_AGI

# 全局统计对象
stats = ConnectionStats()
call_tracker = CallTracker()

# 获取AGI配置
agi_config = get_agi_config()

# 音频文件缓存 - 避免重复读取CSV
_audio_files_cache = None
_audio_cache_lock = threading.Lock()

def load_audio_files_from_csv():
    """从CSV文件加载音频文件名 - 带缓存"""
    global _audio_files_cache
    
    if _audio_files_cache is not None:
        return _audio_files_cache
    
    with _audio_cache_lock:
        if _audio_files_cache is not None:
            return _audio_files_cache
            
        csv_file = os.path.join(os.path.dirname(__file__), 'settings', 'audio_files.csv')
        
        try:
            with open(csv_file, 'r', encoding='utf-8') as file:
                reader = csv.reader(file)
                # 跳过标题行
                next(reader)
                # 读取音频文件名行
                audio_row = next(reader)
                _audio_files_cache = [audio.strip() for audio in audio_row if audio.strip()]
                return _audio_files_cache
        except Exception as e:
            logger.warning(f"读取CSV文件失败: {e}")
            _audio_files_cache = ['prompt1.ulaw', 'prompt5.ulaw', 'prompt3.ulaw', 'prompt4.ulaw', 'prompt5.ulaw']
            return _audio_files_cache

def send_call_info_to_shared_memory(channel, unique_id, display_callerid, callerid_name, context, extension, priority, request):
    """发送呼叫信息到共享内存收集器"""
    call_data = {
        'channel': channel,
        'unique_id': unique_id,
        'callerid_num': display_callerid,
        'callerid_name': callerid_name,
        'context': context,
        'extension': extension,
        'priority': priority,
        'request': request,
        'agi_args': f"shared_call_{int(time.time())}"
    }
    
    # 直接调用，不记录详细日志
    return add_call_record_shared(call_data)

def send_audio_play_to_shared_memory(channel, unique_id, display_callerid, callerid_name, round_num, audio_file, success, error=None):
    """发送音频播放信息到共享内存收集器"""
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
    
    # 直接调用，不记录详细日志
    return add_audio_play_record_shared(audio_data)

def send_call_end_to_shared_memory(channel, unique_id, call_end_time, duration):
    """发送呼叫结束信息到共享内存收集器"""
    end_data = {
        'channel': channel,
        'unique_id': unique_id,
        'call_end_time': call_end_time.isoformat(),
        'duration': duration
    }
    
    # 直接调用，不记录详细日志
    return add_call_end_record_shared(end_data)

def handle_call(agi, conn, addr):
    """处理单个来电 - 共享内存版本"""
    channel = None
    
    try:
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
            match = re.search(r'/(\d+)-', channel)
            if match:
                callerid_num = match.group(1)
            else:
                match = re.search(r'/(\d+)$', channel)
                if match:
                    callerid_num = match.group(1)
        
        # 处理新的唯一呼叫者ID格式
        if '-' in callerid_num and callerid_num.count('-') == 1:
            base_ext = callerid_num.split('-')[0]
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
        
        # 开始跟踪这个呼叫
        call_tracker.start_call(channel, caller_info, addr)
        stats.connection_started()
        
        # 发送呼叫信息到共享内存收集器
        priority = getattr(agi, 'env', {}).get('agi_priority', '1')
        request = getattr(agi, 'env', {}).get('agi_request', 'fastagi_concurrent_shared.py')
        
        send_call_info_to_shared_memory(channel, unique_id, display_callerid, callerid_name, context, extension, priority, request)
        
        # 从缓存获取音频文件
        audio_files = load_audio_files_from_csv()
        total_files = len(audio_files)
        
        if total_files == 0:
            logger.error(f"[{channel}] 没有音频文件")
            stats.connection_completed()
            call_tracker.end_call(channel, 'failed')
            return
        
        # 循环播放5次
        for round_num in range(5):
            # 从缓存获取音频文件
            audio_file = audio_files[round_num % total_files]
            
            if audio_file:
                # 移除文件扩展名
                audio_name = audio_file.rsplit('.', 1)[0] if '.' in audio_file else audio_file
                
                # 播放音频文件
                try:
                    result = agi.stream_file(audio_name)
                    call_tracker.log_audio_play(channel, audio_name, success=True)
                    
                    # 发送音频播放成功信息到共享内存收集器
                    send_audio_play_to_shared_memory(channel, unique_id, display_callerid, callerid_name, round_num + 1, audio_file, True)
                    
                except Exception as play_error:
                    call_tracker.log_audio_play(channel, audio_name, success=False, error=str(play_error))
                    logger.error(f"[{channel}] 播放失败: {audio_name} - {str(play_error)}")
                    
                    # 发送音频播放失败信息到共享内存收集器
                    send_audio_play_to_shared_memory(channel, unique_id, display_callerid, callerid_name, round_num + 1, audio_file, False, str(play_error))
                    continue
            
            # 在每次播放后等待（除了最后一次）
            if round_num < 4:  # 不是最后一轮
                delay = agi_config.get('delay_between_audio', 1)
                time.sleep(delay)
        
        # 更新呼叫结束信息
        call_end_time = datetime.now()
        call_info = call_tracker.get_call_summary(channel)
        total_duration = 0
        
        if call_info and 'start_time' in call_info:
            try:
                duration_seconds = (call_end_time - call_info['start_time']).total_seconds()
                total_duration = round(duration_seconds, 2)
                
                # 发送呼叫结束信息到共享内存收集器
                send_call_end_to_shared_memory(channel, unique_id, call_end_time, total_duration)
                
            except (ValueError, TypeError) as e:
                logger.error(f"[{channel}] 时间计算错误: {e}")
        
        try:
            agi.hangup()
        except:
            pass
        
        stats.connection_completed()
        call_tracker.end_call(channel, 'completed')
            
    except Exception as e:
        if channel:
            call_tracker.log_error(channel, "处理错误", f"处理来电时发生错误: {e}")
        logger.error(f"[{channel}] 处理来电时发生错误: {e}")
        
        try:
            agi.hangup()
        except:
            pass
        
        stats.connection_failed()
        if channel:
            call_tracker.end_call(channel, 'failed')
    finally:
        # 快速清理
        try:
            if conn:
                conn.close()
        except Exception as e:
            logger.error(f"关闭连接时发生错误: {e}")

def signal_handler(signum, frame):
    """信号处理器，用于优雅关闭"""
    logger.info("收到关闭信号，正在优雅关闭服务器...")
    
    # 输出共享内存收集器统计信息
    try:
        collector_stats = get_collector_stats_shared()
        logger.info("共享内存收集器统计信息:")
        logger.info(f"  总收集数: {collector_stats['total_collected']}")
        logger.info(f"  总处理数: {collector_stats['total_processed']}")
        logger.info(f"  当前队列: {collector_stats['current_queues']}")
    except Exception as e:
        logger.error(f"获取收集器统计信息失败: {e}")
    
    sys.exit(0)

def main():
    """主函数 - 启动共享内存版本的高并发FastAGI服务器"""
    logger.info("=" * 60)
    logger.info("启动共享内存版本的高并发FastAGI服务器...")
    logger.info("=" * 60)
    
    # 测试CSV文件加载
    audio_files = load_audio_files_from_csv()
    logger.info(f"加载的音频文件: {audio_files}")
    
    # 输出共享内存收集器初始状态
    try:
        collector_stats = get_collector_stats_shared()
        logger.info("=" * 60)
        logger.info("共享内存收集器初始状态:")
        logger.info(f"  总收集数: {collector_stats['total_collected']}")
        logger.info(f"  总处理数: {collector_stats['total_processed']}")
        logger.info(f"  当前队列: {collector_stats['current_queues']}")
        logger.info("=" * 60)
    except Exception as e:
        logger.error(f"获取收集器统计信息失败: {e}")
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 创建TCP套接字
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('0.0.0.0', 4573))  # 监听所有接口，端口4573
    server_socket.listen(NUM_SOCKET_LISTEN)  # 增加监听队列大小
    
    logger.info("共享内存版本的高并发FastAGI服务器正在监听端口4573...")
    logger.info("支持160+并发连接")
    logger.info("音频文件将从CSV文件缓存读取")
    logger.info("数据库操作通过共享内存数据结构处理")
    logger.info("请确保后台数据库处理器正在运行")
    logger.info("已移除文件锁和频繁的日志记录")
    
    # 创建线程池，支持160+并发连接
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        logger.info(f"线程池已启动，最大工作线程数: {MAX_WORKERS}")
        
        while True:
            try:
                conn, addr = server_socket.accept()
                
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
