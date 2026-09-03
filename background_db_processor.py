#!/usr/bin/env python3

"""
后台数据库处理器
从内存收集器获取数据并批量插入数据库
"""

import time
import logging
import signal
import sys
from datetime import datetime
from typing import Dict, List, Any

# 导入自定义模块
from src.db.shared_memory_collector import get_global_shared_collector, get_collector_stats_shared
from src.db.database import get_connection_pool, close_connection_pool, execute_db_operation
from src.db.db_operations import record_call_info_db, get_total_audio_count_db, get_next_audio_file_db
from src.db.audio_debug import create_audio_debug_table, record_audio_play_debug, update_call_end_debug

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(f'background_processor_{datetime.now().strftime("%Y%m%d_%H%M%S")}.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

class BackgroundDBProcessor:
    """后台数据库处理器"""
    
    def __init__(self, batch_size=100, process_interval=5.0):
        """
        初始化后台处理器
        
        Args:
            batch_size: 批量处理大小
            process_interval: 处理间隔（秒）
        """
        self.batch_size = batch_size
        self.process_interval = process_interval
        self.running = False
        self.collector = get_global_shared_collector()
        
        # 统计信息
        self.total_processed = 0
        self.total_errors = 0
        self.start_time = None
        
        logger.info(f"后台数据库处理器初始化完成")
        logger.info(f"批量大小: {batch_size}, 处理间隔: {process_interval}秒")
    
    def process_call_records(self, records: List[Dict[str, Any]]) -> int:
        """处理呼叫记录"""
        processed = 0
        for record in records:
            try:
                data = record['data']
                success = execute_db_operation(
                    record_call_info_db,
                    data['channel'], data['unique_id'], data['callerid_num'], data['callerid_name'],
                    data['context'], data['extension'], data['priority'], data['request'], data['agi_args']
                )
                if success:
                    processed += 1
                else:
                    self.total_errors += 1
                    logger.warning(f"呼叫记录插入失败: {data['channel']}")
            except Exception as e:
                self.total_errors += 1
                logger.error(f"处理呼叫记录异常: {e}")
        return processed
    
    def process_audio_play_records(self, records: List[Dict[str, Any]]) -> int:
        """处理音频播放记录"""
        processed = 0
        for record in records:
            try:
                data = record['data']
                play_time = datetime.fromisoformat(data['play_time'])
                success = execute_db_operation(
                    record_audio_play_debug,
                    data['channel'], data['unique_id'], data['callerid_num'], data['callerid_name'],
                    data['round'], data['audio_file'], data['success'], data['error'], play_time
                )
                if success:
                    processed += 1
                else:
                    self.total_errors += 1
                    logger.warning(f"音频播放记录插入失败: {data['channel']}")
            except Exception as e:
                self.total_errors += 1
                logger.error(f"处理音频播放记录异常: {e}")
        return processed
    
    def process_call_end_records(self, records: List[Dict[str, Any]]) -> int:
        """处理呼叫结束记录"""
        processed = 0
        for record in records:
            try:
                data = record['data']
                call_end_time = datetime.fromisoformat(data['call_end_time'])
                success = execute_db_operation(
                    update_call_end_debug,
                    data['channel'], data['unique_id'], call_end_time, data['duration']
                )
                if success:
                    processed += 1
                else:
                    self.total_errors += 1
                    logger.warning(f"呼叫结束记录插入失败: {data['channel']}")
            except Exception as e:
                self.total_errors += 1
                logger.error(f"处理呼叫结束记录异常: {e}")
        return processed
    
    def process_batch(self) -> int:
        """处理一批数据"""
        try:
            # 从内存收集器获取批量数据
            batch_data = self.collector.get_batch_data(self.batch_size)
            
            total_processed = 0
            
            # 处理呼叫记录
            if batch_data['call_records']:
                processed = self.process_call_records(batch_data['call_records'])
                total_processed += processed
                logger.debug(f"处理呼叫记录: {processed}/{len(batch_data['call_records'])}")
            
            # 处理音频播放记录
            if batch_data['audio_play_records']:
                processed = self.process_audio_play_records(batch_data['audio_play_records'])
                total_processed += processed
                logger.debug(f"处理音频播放记录: {processed}/{len(batch_data['audio_play_records'])}")
            
            # 处理呼叫结束记录
            if batch_data['call_end_records']:
                processed = self.process_call_end_records(batch_data['call_end_records'])
                total_processed += processed
                logger.debug(f"处理呼叫结束记录: {processed}/{len(batch_data['call_end_records'])}")
            
            if total_processed > 0:
                self.total_processed += total_processed
                logger.info(f"批量处理完成: {total_processed} 条记录")
            
            return total_processed
            
        except Exception as e:
            logger.error(f"批量处理异常: {e}")
            return 0
    
    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        collector_stats = get_collector_stats_shared()
        uptime = time.time() - self.start_time if self.start_time else 0
        
        return {
            'running': self.running,
            'uptime_seconds': uptime,
            'total_processed': self.total_processed,
            'total_errors': self.total_errors,
            'collector_stats': collector_stats,
            'process_rate': self.total_processed / uptime if uptime > 0 else 0
        }
    
    def run(self):
        """运行后台处理器"""
        logger.info("启动后台数据库处理器...")
        self.running = True
        self.start_time = time.time()
        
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
            logger.error(f"数据库初始化失败: {e}")
            return
        
        consecutive_empty_batches = 0
        max_empty_batches = 10  # 连续10次空批次后降低处理频率
        
        try:
            while self.running:
                start_time = time.time()
                
                # 处理一批数据
                processed = self.process_batch()
                
                if processed == 0:
                    consecutive_empty_batches += 1
                else:
                    consecutive_empty_batches = 0
                
                # 计算处理时间
                process_time = time.time() - start_time
                
                # 动态调整处理间隔
                if consecutive_empty_batches >= max_empty_batches:
                    # 没有数据时，增加处理间隔
                    sleep_time = min(self.process_interval * 2, 30.0)
                else:
                    sleep_time = max(self.process_interval - process_time, 0.1)
                
                # 每100次处理报告一次统计信息
                if self.total_processed > 0 and self.total_processed % 100 == 0:
                    stats = self.get_stats()
                    logger.info(f"统计信息: 已处理={self.total_processed}, 错误={self.total_errors}, "
                              f"速率={stats['process_rate']:.2f}条/秒, 队列={stats['collector_stats']['current_queues']['total']}")
                
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logger.info("收到中断信号，正在停止...")
        except Exception as e:
            logger.error(f"后台处理器异常: {e}")
        finally:
            self.running = False
            close_connection_pool()
            logger.info("后台数据库处理器已停止")
    
    def stop(self):
        """停止后台处理器"""
        self.running = False

# 全局处理器实例
processor = None

def signal_handler(signum, frame):
    """信号处理器"""
    global processor
    if processor:
        processor.stop()
    sys.exit(0)

def main():
    """主函数"""
    global processor
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 创建并运行处理器
    processor = BackgroundDBProcessor(batch_size=100, process_interval=2.0)
    
    try:
        processor.run()
    except Exception as e:
        logger.error(f"处理器运行异常: {e}")
    finally:
        if processor:
            processor.stop()

if __name__ == '__main__':
    main()
