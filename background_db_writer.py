#!/usr/bin/env python3

"""
后台数据库写入进程
从内存数据收集器获取数据，进行批量数据库插入
"""

import time
import logging
import signal
import sys
from datetime import datetime
from typing import Dict, List, Any

# 导入自定义模块
from src.db.database import get_connection_pool, close_connection_pool
from src.db.audio_debug import create_audio_debug_table
from src.db.batch_operations import batch_insert_call_records, batch_insert_audio_play_records, batch_update_call_end_records
from src.db.memory_collector import get_global_collector, get_batch_data, get_collector_stats
from src.utils.config import get_logging_config

# 配置日志
logging_config = get_logging_config()

# 设置日志
import os
log_dir = logging_config['log_directory']
if not os.path.exists(log_dir):
    os.makedirs(log_dir, exist_ok=True)

log_file = f"{log_dir}/background_db_writer_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

logging.basicConfig(
    level=logging.DEBUG,  # 改为DEBUG级别以显示更多日志
    format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.FileHandler(log_file, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

class BackgroundDBWriter:
    """后台数据库写入器"""
    
    def __init__(self, batch_size=50, batch_interval=5, max_retries=3):
        """
        初始化后台数据库写入器
        
        Args:
            batch_size: 批量处理大小
            batch_interval: 批量处理间隔（秒）
            max_retries: 最大重试次数
        """
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        self.max_retries = max_retries
        self.running = False
        self.stats = {
            'total_batches': 0,
            'total_records': 0,
            'successful_batches': 0,
            'failed_batches': 0,
            'start_time': None,
            'last_batch_time': None
        }
        
        logger.info(f"后台数据库写入器初始化完成")
        logger.info(f"批量大小: {batch_size}, 处理间隔: {batch_interval}秒")
    
    def start(self):
        """启动后台写入器"""
        logger.info("=" * 60)
        logger.info("启动后台数据库写入器...")
        logger.info("=" * 60)
        
        # 初始化数据库连接池
        try:
            logger.info("初始化数据库连接池...")
            get_connection_pool()
            logger.info("数据库连接池初始化成功")
            
            # 创建音频调试表
            logger.info("创建音频调试表...")
            from src.db.database import execute_db_operation
            execute_db_operation(create_audio_debug_table)
            logger.info("音频调试表创建完成")
            
        except Exception as e:
            logger.error(f"数据库初始化失败: {e}")
            return False
        
        self.running = True
        self.stats['start_time'] = datetime.now()
        
        # 注册信号处理器
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info("后台数据库写入器已启动")
        logger.info("等待数据中... (按Ctrl+C停止)")
        
        # 输出初始状态
        try:
            collector_stats = get_collector_stats()
            logger.info("初始内存收集器状态:")
            logger.info(f"  总收集数: {collector_stats['total_collected']}")
            logger.info(f"  总处理数: {collector_stats['total_processed']}")
            logger.info(f"  当前队列: {collector_stats['current_queues']}")
        except Exception as e:
            logger.error(f"获取初始收集器状态失败: {e}")
        
        try:
            self._run_loop()
        except KeyboardInterrupt:
            logger.info("收到中断信号，正在停止...")
        except Exception as e:
            logger.error(f"后台写入器运行异常: {e}")
        finally:
            self._cleanup()
        
        return True
    
    def _run_loop(self):
        """主运行循环"""
        last_stats_time = time.time()
        stats_interval = 60  # 每分钟输出一次统计信息
        loop_count = 0
        
        logger.info("后台写入器主循环已启动")
        
        while self.running:
            try:
                loop_count += 1
                
                # 获取批量数据
                logger.debug(f"循环 #{loop_count}: 从内存收集器获取批量数据...")
                batch_data = get_batch_data(self.batch_size)
                
                # 检查是否有数据需要处理
                total_records = (len(batch_data['call_records']) + 
                               len(batch_data['audio_play_records']) + 
                               len(batch_data['call_end_records']))
                
                logger.debug(f"循环 #{loop_count}: 获取到 {total_records} 条记录 "
                           f"(呼叫={len(batch_data['call_records'])}, "
                           f"音频={len(batch_data['audio_play_records'])}, "
                           f"结束={len(batch_data['call_end_records'])})")
                
                if total_records > 0:
                    logger.info(f"循环 #{loop_count}: 开始处理批量数据: 呼叫={len(batch_data['call_records'])}, "
                               f"音频={len(batch_data['audio_play_records'])}, "
                               f"结束={len(batch_data['call_end_records'])}")
                    
                    # 处理批量数据
                    success = self._process_batch(batch_data)
                    
                    if success:
                        self.stats['successful_batches'] += 1
                        logger.info(f"循环 #{loop_count}: 批量数据处理成功")
                    else:
                        self.stats['failed_batches'] += 1
                        logger.error(f"循环 #{loop_count}: 批量数据处理失败")
                    
                    self.stats['total_batches'] += 1
                    self.stats['total_records'] += total_records
                    self.stats['last_batch_time'] = datetime.now()
                else:
                    # 没有数据时也记录，但频率较低
                    if loop_count % 12 == 0:  # 每12次循环（约1分钟）记录一次
                        logger.debug(f"循环 #{loop_count}: 暂无数据需要处理")
                
                # 定期输出统计信息
                current_time = time.time()
                if current_time - last_stats_time >= stats_interval:
                    self._output_stats()
                    last_stats_time = current_time
                
                # 等待下一批处理
                logger.debug(f"循环 #{loop_count}: 等待 {self.batch_interval} 秒后继续...")
                time.sleep(self.batch_interval)
                
            except Exception as e:
                logger.error(f"循环 #{loop_count}: 处理批量数据时发生错误: {e}")
                time.sleep(self.batch_interval)
    
    def _process_batch(self, batch_data: Dict[str, List[Dict[str, Any]]]) -> bool:
        """处理批量数据"""
        try:
            logger.debug("开始处理批量数据...")
            
            # 获取数据库连接
            connection_pool = get_connection_pool()
            if not connection_pool:
                logger.error("无法获取数据库连接池")
                return False
            
            logger.debug("成功获取数据库连接池")
            connection = connection_pool.getconn()
            logger.debug("成功获取数据库连接")
            
            try:
                success = True
                
                # 处理呼叫记录
                if batch_data['call_records']:
                    logger.debug(f"开始处理 {len(batch_data['call_records'])} 条呼叫记录")
                    call_data = [record['data'] for record in batch_data['call_records']]
                    logger.debug(f"呼叫记录数据示例: {call_data[0] if call_data else 'None'}")
                    
                    if not batch_insert_call_records(connection, call_data):
                        logger.error("批量插入呼叫记录失败")
                        success = False
                    else:
                        logger.debug("呼叫记录批量插入成功")
                
                # 处理音频播放记录
                if batch_data['audio_play_records']:
                    logger.debug(f"开始处理 {len(batch_data['audio_play_records'])} 条音频播放记录")
                    audio_data = [record['data'] for record in batch_data['audio_play_records']]
                    logger.debug(f"音频播放记录数据示例: {audio_data[0] if audio_data else 'None'}")
                    
                    if not batch_insert_audio_play_records(connection, audio_data):
                        logger.error("批量插入音频播放记录失败")
                        success = False
                    else:
                        logger.debug("音频播放记录批量插入成功")
                
                # 处理呼叫结束记录
                if batch_data['call_end_records']:
                    logger.debug(f"开始处理 {len(batch_data['call_end_records'])} 条呼叫结束记录")
                    end_data = [record['data'] for record in batch_data['call_end_records']]
                    logger.debug(f"呼叫结束记录数据示例: {end_data[0] if end_data else 'None'}")
                    
                    if not batch_update_call_end_records(connection, end_data):
                        logger.error("批量更新呼叫结束记录失败")
                        success = False
                    else:
                        logger.debug("呼叫结束记录批量更新成功")
                
                logger.debug(f"批量数据处理完成，结果: {'成功' if success else '失败'}")
                return success
                
            finally:
                connection_pool.putconn(connection)
                logger.debug("数据库连接已归还到连接池")
                
        except Exception as e:
            logger.error(f"处理批量数据时发生异常: {e}")
            import traceback
            logger.error(f"异常堆栈: {traceback.format_exc()}")
            return False
    
    def _output_stats(self):
        """输出统计信息"""
        try:
            # 获取收集器统计信息
            collector_stats = get_collector_stats()
            
            # 计算运行时间
            if self.stats['start_time']:
                runtime = datetime.now() - self.stats['start_time']
                runtime_str = str(runtime).split('.')[0]  # 去掉微秒
            else:
                runtime_str = "未知"
            
            logger.info("=" * 60)
            logger.info("后台数据库写入器统计信息")
            logger.info("=" * 60)
            logger.info(f"运行时间: {runtime_str}")
            logger.info(f"总批次数: {self.stats['total_batches']}")
            logger.info(f"成功批次数: {self.stats['successful_batches']}")
            logger.info(f"失败批次数: {self.stats['failed_batches']}")
            logger.info(f"总记录数: {self.stats['total_records']}")
            logger.info(f"最后处理时间: {self.stats['last_batch_time']}")
            logger.info("")
            logger.info("内存收集器状态:")
            logger.info(f"  总收集数: {collector_stats['total_collected']}")
            logger.info(f"  总处理数: {collector_stats['total_processed']}")
            logger.info(f"  当前队列: {collector_stats['current_queues']}")
            logger.info("=" * 60)
            
        except Exception as e:
            logger.error(f"输出统计信息失败: {e}")
    
    def _signal_handler(self, signum, frame):
        """信号处理器"""
        logger.info(f"收到信号 {signum}，正在停止后台写入器...")
        logger.info("正在等待当前处理完成...")
        self.running = False
    
    def _cleanup(self):
        """清理资源"""
        logger.info("正在清理资源...")
        
        # 输出最终统计信息
        self._output_stats()
        
        # 关闭数据库连接池
        try:
            close_connection_pool()
            logger.info("数据库连接池已关闭")
        except Exception as e:
            logger.error(f"关闭数据库连接池失败: {e}")
        
        # 强制备份剩余数据
        try:
            logger.info("开始备份剩余数据...")
            collector = get_global_collector()
            collector.force_backup()
            logger.info("剩余数据已备份")
        except Exception as e:
            logger.error(f"备份剩余数据失败: {e}")
        
        logger.info("后台数据库写入器已停止")
        logger.info("=" * 60)

def main():
    """主函数"""
    # 创建并启动后台写入器
    writer = BackgroundDBWriter(
        batch_size=50,      # 批量大小
        batch_interval=5,   # 处理间隔5秒
        max_retries=3       # 最大重试次数
    )
    
    success = writer.start()
    
    if success:
        logger.info("后台数据库写入器正常退出")
        sys.exit(0)
    else:
        logger.error("后台数据库写入器异常退出")
        sys.exit(1)

if __name__ == '__main__':
    main()
