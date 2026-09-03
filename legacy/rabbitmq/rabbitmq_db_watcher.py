#!/usr/bin/env python3

"""
RabbitMQ数据库操作监听器
从RabbitMQ队列读取消息，进行批量数据库插入以优化性能
"""

import pika
import json
import logging
import time
import sys
from datetime import datetime
from collections import defaultdict, deque
import threading
from concurrent.futures import ThreadPoolExecutor

# 导入自定义模块
from src.db.database import get_connection_pool, close_connection_pool, execute_db_operation
from src.db.audio_debug import (create_audio_debug_table, record_audio_play_debug, update_call_end_debug)
from src.db.db_operations import (record_call_info_db, get_total_audio_count_db, get_next_audio_file_db)
from src.db.batch_operations import BatchInsertManager, process_all_batches
from src.utils.config import get_logging_config
from src.utils.console_logging import setup_filtered_logging

# 配置日志
logging_config = get_logging_config()

# 设置简单的日志系统 - 同时输出到控制台和文件
import os

# 确保日志目录存在
log_dir = logging_config['log_directory']
if not os.path.exists(log_dir):
    os.makedirs(log_dir, exist_ok=True)

# 设置日志文件路径
log_file = f"{log_dir}/rabbitmq_watcher_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(log_file, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)  # 同时输出到控制台
    ]
)

logger = logging.getLogger(__name__)

# RabbitMQ配置
RABBITMQ_HOST = 'localhost'
RABBITMQ_PORT = 5672
RABBITMQ_USER = 'guest'
RABBITMQ_PASSWORD = 'guest'
RABBITMQ_VHOST = '/'
RABBITMQ_QUEUE = 'fastagi_db_operations'

# 批量处理配置
BATCH_SIZE = 50  # 批量大小
BATCH_TIMEOUT = 5  # 批量超时时间（秒）
MAX_RETRIES = 3  # 最大重试次数

class BatchProcessor:
    """批量处理器 - 使用真正的批量INSERT操作"""
    
    def __init__(self):
        self.batch_manager = BatchInsertManager()
        self.last_batch_time = time.time()
        
    def add_message(self, message_type, data):
        """添加消息到批量队列"""
        if message_type == 'call_start':
            self.batch_manager.add_call_record(data)
        elif message_type == 'audio_play':
            self.batch_manager.add_audio_play_record(data)
        elif message_type == 'call_end':
            self.batch_manager.add_call_end_record(data)
        
        # 检查是否需要处理批量
        current_time = time.time()
        call_count, audio_count, end_count = self.batch_manager.get_batch_sizes()
        
        if (call_count >= BATCH_SIZE or 
            audio_count >= BATCH_SIZE or 
            end_count >= BATCH_SIZE or
            current_time - self.last_batch_time >= BATCH_TIMEOUT):
            self.process_batches()
    
    def process_batches(self):
        """处理所有批量数据 - 使用真正的批量INSERT"""
        call_count, audio_count, end_count = self.batch_manager.get_batch_sizes()
        
        if call_count == 0 and audio_count == 0 and end_count == 0:
            return
        
        logger.info(f"开始批量处理: 呼叫记录={call_count}, 音频播放={audio_count}, 呼叫结束={end_count}")
        
        try:
            # 获取数据库连接
            connection_pool = get_connection_pool()
            if not connection_pool:
                logger.error("无法获取数据库连接池")
                return
            
            # 使用连接池中的连接进行批量处理
            connection = connection_pool.getconn()
            try:
                success = process_all_batches(connection, self.batch_manager)
                if success:
                    logger.info("批量处理成功完成")
                else:
                    logger.error("批量处理部分失败")
            finally:
                connection_pool.putconn(connection)
            
            self.last_batch_time = time.time()
            
        except Exception as e:
            logger.error(f"批量处理时发生错误: {e}")
            # 注意：这里不重新加入队列，因为批量管理器已经清空了数据
            # 在实际生产环境中，可能需要实现更复杂的重试机制

class RabbitMQConsumer:
    """RabbitMQ消费者"""
    
    def __init__(self):
        self.connection = None
        self.channel = None
        self.batch_processor = BatchProcessor()
        self.running = False
        
    def connect(self):
        """连接到RabbitMQ"""
        try:
            logger.info(f"正在连接到RabbitMQ: {RABBITMQ_HOST}:{RABBITMQ_PORT}")
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
            parameters = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                virtual_host=RABBITMQ_VHOST,
                credentials=credentials,
                heartbeat=600,
                blocked_connection_timeout=300
            )
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            # 声明队列
            logger.info(f"声明队列: {RABBITMQ_QUEUE}")
            self.channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
            
            # 设置QoS
            self.channel.basic_qos(prefetch_count=100)
            
            logger.info("RabbitMQ消费者连接成功")
            return True
            
        except Exception as e:
            logger.error(f"RabbitMQ消费者连接失败: {e}")
            logger.error(f"请检查RabbitMQ服务是否运行: sudo systemctl status rabbitmq-server")
            return False
    
    def start_consuming(self):
        """开始消费消息"""
        if not self.connect():
            return False
        
        self.running = True
        
        # 设置消息处理回调
        self.channel.basic_consume(
            queue=RABBITMQ_QUEUE,
            on_message_callback=self.process_message,
            auto_ack=True
        )
        
        logger.info("开始监听RabbitMQ消息...")
        
        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            logger.info("收到中断信号，停止消费...")
            self.stop_consuming()
        except Exception as e:
            logger.error(f"消费消息时发生错误: {e}")
            return False
        
        return True
    
    def process_message(self, channel, method, properties, body):
        """处理接收到的消息"""
        try:
            logger.info(f"收到消息，大小: {len(body)} 字节")
            message = json.loads(body.decode('utf-8'))
            message_type = message.get('type')
            data = message.get('data')
            
            if message_type and data:
                logger.info(f"处理消息类型: {message_type}")
                logger.info(f"消息数据: {data}")
                self.batch_processor.add_message(message_type, data)
            else:
                logger.warning(f"无效的消息格式: {message}")
                
        except json.JSONDecodeError as e:
            logger.error(f"解析消息JSON失败: {e}")
            logger.error(f"原始消息: {body}")
        except Exception as e:
            logger.error(f"处理消息失败: {e}")
            logger.error(f"消息内容: {body}")
    
    def stop_consuming(self):
        """停止消费"""
        self.running = False
        if self.channel and not self.channel.is_closed:
            self.channel.stop_consuming()
        if self.connection and not self.connection.is_closed:
            self.connection.close()
        logger.info("RabbitMQ消费者已停止")

def signal_handler(signum, frame):
    """信号处理器"""
    logger.info("收到关闭信号，正在关闭RabbitMQ监听器...")
    sys.exit(0)

def main():
    """主函数"""
    logger.info("=" * 50)
    logger.info("启动RabbitMQ数据库操作监听器...")
    logger.info("=" * 50)
    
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
        logger.error("请检查数据库连接配置")
        return
    
    # 注册信号处理器
    import signal
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 创建并启动消费者
    consumer = RabbitMQConsumer()
    
    try:
        logger.info("开始监听RabbitMQ消息...")
        logger.info("等待消息中... (按Ctrl+C停止)")
        consumer.start_consuming()
    except Exception as e:
        logger.error(f"启动消费者失败: {e}")
    finally:
        # 清理资源
        consumer.stop_consuming()
        close_connection_pool()
        logger.info("RabbitMQ监听器已关闭")

if __name__ == '__main__':
    main()
