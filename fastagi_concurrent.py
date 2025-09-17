#!/usr/bin/env python3

"""
高并发FastAGI服务器 - 支持160+并发呼叫
使用线程池处理并发连接，支持大量同时呼叫
"""

import socket, sys, time, threading, logging, signal
from concurrent.futures import ThreadPoolExecutor
from asterisk.agi import AGI
from datetime import datetime

# 导入自定义模块
from src.db.database import get_connection_pool, close_connection_pool, execute_db_operation
from src.db.audio_debug import (create_audio_debug_table, record_audio_play_debug, update_call_end_debug)
from src.db.db_operations import (record_call_info_db, get_total_audio_count_db, get_next_audio_file_db)
from src.utils.call_tracker import CallTracker, ConnectionStats
from src.utils.config import get_audio_config, get_logging_config, get_improved_logging_config, get_agi_config, NUM_SOCKET_LISTEN, MAX_WORKERS_AGI
from src.utils.logging_manager import initialize_logging_manager, cleanup_logging_manager

# 配置日志
logging_config = get_logging_config()
improved_logging_config = get_improved_logging_config()

# 设置传统日志（保持向后兼容）
logging.basicConfig(
    level=getattr(logging, logging_config['log_level']),
    format=logging_config['log_format'],
    handlers=[
        logging.FileHandler(f"{logging_config['log_directory']}/{logging_config['log_file']}"),
        logging.StreamHandler(sys.stderr)
    ]
)

logger = logging.getLogger(__name__)

# 初始化改进的日志管理器
logging_manager = initialize_logging_manager(improved_logging_config['log_directory'])

# 呼叫跟踪和连接统计类已移动到 lib/call_tracker.py 模块

MAX_WORKERS = MAX_WORKERS_AGI   # change here

# 全局统计对象
stats = ConnectionStats()
call_tracker = CallTracker()

# 获取AGI配置
agi_config = get_agi_config()

def agi_verbose_if_enabled(agi, message):
    """根据配置决定是否向Asterisk控制台输出verbose信息"""
    if agi_config.get('enable_verbose', False):
        agi.verbose(message)

def handle_call(agi, conn, addr):
    """处理单个来电"""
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
        # 如果呼叫者ID包含连字符，提取基础分机号用于数据库记录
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
        'callerid_num': display_callerid,  # 使用显示用的呼叫者ID
        'callerid_name': callerid_name,
        'context': context,
        'extension': extension,
        'base_ext': base_ext  # 基础分机号用于数据库记录
    }
    
    # 创建个体日志记录器
    individual_logger = logging_manager.create_individual_logger(channel, caller_info)
    
    # 记录调试信息
    individual_logger.log_event("调试信息", f"原始AGI环境变量 - callerid: {getattr(agi, 'env', {}).get('agi_callerid', 'N/A')}, "
                                        f"calleridname: {getattr(agi, 'env', {}).get('agi_calleridname', 'N/A')}, "
                                        f"channel: {channel}")
    individual_logger.log_event("调试信息", f"处理后的callerid_num: {display_callerid}, 基础分机号: {base_ext}")
    
    # 同时记录到传统日志
    logger.info(f"[{channel}] 调试信息 - 原始callerid: {getattr(agi, 'env', {}).get('agi_callerid', 'N/A')}, "
                f"处理后callerid_num: {display_callerid}, 基础分机号: {base_ext}")
    
    # 开始跟踪这个呼叫
    call_tracker.start_call(channel, caller_info, addr)
    
    try:
        stats.connection_started()
        call_tracker.log_event(channel, "连接开始", f"来自 {addr} 的连接已建立")
        individual_logger.log_event("连接开始", f"来自 {addr} 的连接已建立", addr=addr)
        agi_verbose_if_enabled(agi, "开始处理来电...")
        
        # 首先更新数据库记录呼叫状态（使用临时连接）
        call_tracker.log_event(channel, "数据库记录", "开始记录呼叫信息到数据库")
        individual_logger.log_event("数据库记录", "开始记录呼叫信息到数据库")
        agi_verbose_if_enabled(agi, "记录呼叫信息到数据库...")
        
        # 获取剩余的AGI环境信息
        priority = getattr(agi, 'env', {}).get('agi_priority', '1')
        request = getattr(agi, 'env', {}).get('agi_request', 'fastagi_concurrent.py')
        agi_args = f"concurrent_call_{int(time.time())}"
        
        # 记录呼叫信息到数据库（使用临时连接）
        call_record_status = execute_db_operation(
            record_call_info_db,
            channel, unique_id, display_callerid, callerid_name,
            context, extension, priority, request, agi_args
        )
        
        if call_record_status:
            call_tracker.log_event(channel, "数据库记录", "呼叫信息记录成功")
            individual_logger.log_event("数据库记录", "呼叫信息记录成功")
            agi_verbose_if_enabled(agi, "呼叫信息记录成功")
        else:
            call_tracker.log_error(channel, "数据库记录", "呼叫信息记录失败，但继续处理")
            individual_logger.log_error("数据库记录", "呼叫信息记录失败，但继续处理")
            agi_verbose_if_enabled(agi, "呼叫信息记录失败，但继续处理")
        
        # 获取音频配置
        audio_config = get_audio_config()
        
        # 获取总音频文件数量（使用临时连接）
        total_files = execute_db_operation(get_total_audio_count_db)
        call_tracker.log_event(channel, "音频查询", f"数据库中共有 {total_files} 个音频文件")
        individual_logger.log_event("音频查询", f"数据库中共有 {total_files} 个音频文件", total_files=total_files)
        
        if total_files == 0:
            agi_verbose_if_enabled(agi, "数据库中没有音频文件")
            call_tracker.log_error(channel, "音频文件", "数据库中没有音频文件")
            individual_logger.log_error("音频文件", "数据库中没有音频文件")
            stats.connection_completed()
            call_tracker.end_call(channel, 'failed')
            individual_logger.log_call_end('failed', reason="数据库中没有音频文件")
            logging_manager.remove_individual_logger(channel)
            return
        
        # 循环播放3次
        for round_num in range(5):
            call_tracker.log_event(channel, "播放轮次", f"开始第 {round_num + 1} 轮播放")
            individual_logger.log_event("播放轮次", f"开始第 {round_num + 1} 轮播放", round=round_num + 1)
            agi_verbose_if_enabled(agi, f"第 {round_num + 1} 轮播放开始...")
            
            # 从数据库获取音频文件（使用临时连接）
            audio_file = execute_db_operation(get_next_audio_file_db, round_num % total_files)
            
            if audio_file:
                # 移除文件扩展名，Asterisk的stream_file只需要文件名
                audio_name = audio_file.rsplit('.', 1)[0] if '.' in audio_file else audio_file
                
                call_tracker.log_event(channel, "音频准备", f"准备播放音频文件: {audio_file} (使用名称: {audio_name})")
                individual_logger.log_event("音频准备", f"准备播放音频文件: {audio_file} (使用名称: {audio_name})", 
                                           audio_file=audio_file, audio_name=audio_name, round=round_num + 1)
                agi_verbose_if_enabled(agi, f"播放音频文件: {audio_name}")
                
                # 播放音频文件
                audio_play_start_time = datetime.now()
                try:
                    result = agi.stream_file(audio_name)
                    call_tracker.log_audio_play(channel, audio_name, success=True)
                    individual_logger.log_audio_play(audio_name, success=True, round=round_num + 1)
                    agi_verbose_if_enabled(agi, f"完成播放: {audio_name}")
                    
                    # 记录音频播放调试信息（成功）
                    execute_db_operation(
                        record_audio_play_debug,
                        channel, unique_id, display_callerid, callerid_name,
                        round_num + 1, audio_file, success=True, error=None, play_time=audio_play_start_time
                    )
                    
                except Exception as play_error:
                    call_tracker.log_audio_play(channel, audio_name, success=False, error=str(play_error))
                    individual_logger.log_audio_play(audio_name, success=False, error=str(play_error), round=round_num + 1)
                    agi_verbose_if_enabled(agi, f"播放失败: {audio_name}")
                    
                    # 记录音频播放调试信息（失败）
                    execute_db_operation(
                        record_audio_play_debug,
                        channel, unique_id, display_callerid, callerid_name,
                        round_num + 1, audio_file, success=False, error=str(play_error), play_time=audio_play_start_time
                    )
            else:
                call_tracker.log_error(channel, "音频获取", f"第 {round_num + 1} 轮：无法获取音频文件")
                individual_logger.log_error("音频获取", f"第 {round_num + 1} 轮：无法获取音频文件", round=round_num + 1)
                agi_verbose_if_enabled(agi, f"第 {round_num + 1} 轮：无法获取音频文件")
            
            # 在每次播放后等待2秒（除了最后一次）
            if round_num < 2:  # 不是最后一轮
                call_tracker.log_event(channel, "等待", "等待2秒后播放下一轮...")
                individual_logger.log_event("等待", "等待2秒后播放下一轮...", round=round_num + 1)
                agi_verbose_if_enabled(agi, "等待2秒后播放下一轮...")
                # time.sleep(2) # sleep for maintaining time
        
        call_tracker.log_event(channel, "播放完成", "所有音频文件播放完成")
        individual_logger.log_event("播放完成", "所有音频文件播放完成")
        agi_verbose_if_enabled(agi, "所有音频文件播放完成")
        
        # 更新呼叫结束调试信息
        call_end_time = datetime.now()
        call_info = call_tracker.get_call_summary(channel)
        total_duration = 0  # 初始化总持续时间
        
        if call_info and 'start_time' in call_info:
            try:
                # 计算总持续时间，支持小数
                duration_seconds = (call_end_time - call_info['start_time']).total_seconds()
                total_duration = round(duration_seconds, 2)  # 保留2位小数
                execute_db_operation(
                    update_call_end_debug,
                    channel, unique_id, call_end_time, total_duration
                )
            except (ValueError, TypeError) as e:
                call_tracker.log_error(channel, "时间计算错误", f"无法计算呼叫时长: {e}")
                individual_logger.log_error("时间计算错误", f"无法计算呼叫时长: {e}", error=str(e))
        
        agi.hangup()
        
        stats.connection_completed()
        call_tracker.end_call(channel, 'completed')
        individual_logger.log_call_end('completed', duration=total_duration if call_info else 0)
        logging_manager.remove_individual_logger(channel)
            
    except Exception as e:
        call_tracker.log_error(channel, "处理错误", f"处理来电时发生错误: {e}")
        individual_logger.log_error("处理错误", f"处理来电时发生错误: {e}", error=str(e))
        agi_verbose_if_enabled(agi, f"处理来电时发生错误: {e}")
        
        agi.hangup()
        stats.connection_failed()
        call_tracker.end_call(channel, 'failed')
        individual_logger.log_call_end('failed', error=str(e))
        logging_manager.remove_individual_logger(channel)
    finally:
        # 确保连接被关闭
        try:
            conn.close()
            call_tracker.log_event(channel, "连接关闭", f"来自 {addr} 的连接已关闭")
            individual_logger.log_event("连接关闭", f"来自 {addr} 的连接已关闭", addr=addr)
            print("just finally exited")
            return
        except:
            pass
    

def signal_handler(signum, frame):
    """信号处理器，用于优雅关闭"""
    logger.info("收到关闭信号，正在优雅关闭服务器...")
    # 关闭数据库连接池
    close_connection_pool()
    # 清理日志管理器
    cleanup_logging_manager()
    sys.exit(0)

def main():
    """主函数 - 启动高并发FastAGI服务器"""
    logger.info("启动高并发FastAGI服务器...")
    
    # 记录会话开始信息到新的日志管理器
    if logging_manager:
        session_info = logging_manager.get_session_info()
        logging_manager.log_main_event('info', f"FastAGI服务器启动 - 会话ID: {session_info['session_id']}")
        logging_manager.log_main_event('info', f"会话日志目录: {session_info['session_log_dir']}")
    
    # 初始化数据库连接池
    try:
        logger.info("初始化数据库连接池...")
        get_connection_pool()
        logger.info("数据库连接池初始化成功")
        
        # 创建音频调试表
        logger.info("创建音频调试表...")
        execute_db_operation(create_audio_debug_table)
        logger.info("音频调试表创建完成")
        
    except Exception as e:
        logger.error(f"数据库连接池初始化失败: {e}")
        return
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 创建TCP套接字
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('0.0.0.0', 4573))  # 监听所有接口，端口4573
    server_socket.listen(NUM_SOCKET_LISTEN)  # 增加监听队列大小
    
    logger.info("高并发FastAGI服务器正在监听端口4573...")
    print("高并发FastAGI服务器正在监听端口4573...")
    print("支持160+并发连接")
    
    # 创建线程池，支持160+并发连接
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        logger.info(f"线程池已启动，最大工作线程数: {MAX_WORKERS}")
        
        while True:
            try:
                conn, addr = server_socket.accept()
                logger.info(f"收到来自 {addr} 的新连接")
                
                # 创建AGI对象
                agi = AGI(stdin=conn.makefile('r'), stdout=conn.makefile('w'), stderr=sys.stderr)
                
                # 提交任务到线程池
                future = executor.submit(handle_call, agi, conn, addr)
                
                # 可选：记录future对象以便后续处理
                # 这里我们不需要等待结果，让线程池自动管理
                
            except Exception as e:
                logger.error(f"服务器错误: {e}")
                print(f"服务器错误: {e}")
                break
    
    # 关闭服务器套接字
    server_socket.close()
    logger.info("服务器已关闭")

if __name__ == '__main__':
    main()
