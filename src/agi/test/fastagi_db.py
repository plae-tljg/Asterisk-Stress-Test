#!/usr/bin/env python3

"""
FastAGI服务器 - 数据库音频播放版本
从数据库读取音频文件并播放的流程：
1. 从数据库读取音频文件名
2. 播放音频文件
3. 重复步骤1-2，共播放3次
"""

import socket
import sys
import logging
from asterisk.agi import AGI

# 导入自定义模块
from src.db.database import DatabaseManager # this is already removed since it will fix a connection from connection pool, making other cannot use it
from src.utils.config import get_db_config, get_audio_config, get_logging_config

# 配置日志
logging_config = get_logging_config()
logging.basicConfig(
    level=getattr(logging, logging_config['log_level']),
    format=logging_config['log_format'],
    handlers=[
        logging.FileHandler(f"{logging_config['log_directory']}/{logging_config['log_file']}"),
        logging.StreamHandler(sys.stderr)
    ]
)

logger = logging.getLogger(__name__)

def handle_call(agi):
    """处理来电，从数据库读取音频文件并播放"""
    try:
        logger.info("开始处理来电")
        agi.verbose("开始处理来电...")
        
        # 初始化数据库管理器
        db_manager = DatabaseManager()
        
        # 连接数据库
        if not db_manager.connect():
            agi.verbose("数据库连接失败")
            logger.error("数据库连接失败")
            return
        
        try:
            # 获取音频配置
            audio_config = get_audio_config()
            sounds_dir = audio_config['sounds_directory']
            
            # 获取总音频文件数量
            total_files = db_manager.get_total_audio_count()
            logger.info(f"数据库中共有 {total_files} 个音频文件")
            
            if total_files == 0:
                agi.verbose("数据库中没有音频文件")
                logger.warning("数据库中没有音频文件")
                return
            
            # 循环播放3次
            for round_num in range(3):
                logger.info(f"开始第 {round_num + 1} 轮播放")
                agi.verbose(f"第 {round_num + 1} 轮播放开始...")
                
                # 从数据库获取音频文件（按顺序循环）
                audio_file = db_manager.get_next_audio_file(round_num % total_files)
                
                if audio_file:
                    # 移除文件扩展名，Asterisk的stream_file只需要文件名
                    audio_name = audio_file.rsplit('.', 1)[0] if '.' in audio_file else audio_file
                    
                    logger.info(f"准备播放音频文件: {audio_file} (使用名称: {audio_name})")
                    agi.verbose(f"播放音频文件: {audio_name}")
                    
                    # 播放音频文件
                    try:
                        agi.stream_file(audio_name)
                        logger.info(f"成功播放音频文件: {audio_name}")
                        agi.verbose(f"完成播放: {audio_name}")
                    except Exception as play_error:
                        logger.error(f"播放音频文件失败 {audio_name}: {play_error}")
                        agi.verbose(f"播放失败: {audio_name}")
                else:
                    logger.warning(f"第 {round_num + 1} 轮：无法获取音频文件")
                    agi.verbose(f"第 {round_num + 1} 轮：无法获取音频文件")
            
            logger.info("所有音频文件播放完成")
            agi.verbose("所有音频文件播放完成")
            agi.hangup()
            
        finally:
            # 关闭数据库连接
            db_manager.disconnect()
            
    except Exception as e:
        logger.error(f"处理来电时发生错误: {e}")
        agi.verbose(f"处理来电时发生错误: {e}")

def main():
    """主函数 - 启动FastAGI服务器"""
    logger.info("启动FastAGI数据库服务器...")
    
    # 创建TCP套接字
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(('0.0.0.0', 4573))  # 监听所有接口，端口4573
    server_socket.listen(5)
    
    logger.info("FastAGI数据库服务器正在监听端口4573...")
    print("FastAGI数据库服务器正在监听端口4573...")
    
    while True:
        try:
            conn, addr = server_socket.accept()
            logger.info(f"收到来自 {addr} 的连接")
            print(f"收到来自 {addr} 的连接")
            
            # 创建AGI对象并处理来电
            agi = AGI(stdin=conn.makefile('r'), stdout=conn.makefile('w'), stderr=sys.stderr)
            handle_call(agi)
            
            # 关闭连接
            conn.close()
            logger.info(f"与 {addr} 的连接已关闭")
            
        except Exception as e:
            logger.error(f"服务器错误: {e}")
            print(f"服务器错误: {e}")

if __name__ == '__main__':
    main()
