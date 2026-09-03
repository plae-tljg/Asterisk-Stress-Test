#!/usr/bin/env python3

"""
进程间共享内存收集器
使用multiprocessing.Queue实现进程间数据共享
"""

import multiprocessing
import time
import threading
from datetime import datetime
from typing import Dict, Any, List
import logging

logger = logging.getLogger(__name__)

class SharedMemoryCollector:
    """进程间共享内存收集器"""
    
    def __init__(self, max_memory_records=10000):
        """
        初始化共享内存收集器
        
        Args:
            max_memory_records: 最大内存记录数
        """
        self.max_memory_records = max_memory_records
        
        # 使用multiprocessing.Queue实现进程间共享
        self.call_records = multiprocessing.Queue(maxsize=max_memory_records)
        self.audio_play_records = multiprocessing.Queue(maxsize=max_memory_records)
        self.call_end_records = multiprocessing.Queue(maxsize=max_memory_records)
        
        # 统计信息（使用multiprocessing.Value）
        self.total_collected = multiprocessing.Value('i', 0)
        self.total_processed = multiprocessing.Value('i', 0)
        
        logger.info(f"共享内存收集器初始化完成，最大记录数: {max_memory_records}")
    
    def add_call_record(self, data: Dict[str, Any]) -> bool:
        """添加呼叫记录"""
        try:
            record = {
                'timestamp': datetime.now().isoformat(),
                'type': 'call_start',
                'data': data
            }
            
            # 使用非阻塞方式添加
            try:
                self.call_records.put_nowait(record)
                with self.total_collected.get_lock():
                    self.total_collected.value += 1
                return True
            except:
                # 队列满了，丢弃最旧的记录
                try:
                    self.call_records.get_nowait()  # 移除最旧的
                    self.call_records.put_nowait(record)  # 添加新的
                    with self.total_collected.get_lock():
                        self.total_collected.value += 1
                    return True
                except:
                    return False
            
        except Exception as e:
            logger.error(f"添加呼叫记录失败: {e}")
            return False
    
    def add_audio_play_record(self, data: Dict[str, Any]) -> bool:
        """添加音频播放记录"""
        try:
            record = {
                'timestamp': datetime.now().isoformat(),
                'type': 'audio_play',
                'data': data
            }
            
            # 使用非阻塞方式添加
            try:
                self.audio_play_records.put_nowait(record)
                with self.total_collected.get_lock():
                    self.total_collected.value += 1
                return True
            except:
                # 队列满了，丢弃最旧的记录
                try:
                    self.audio_play_records.get_nowait()  # 移除最旧的
                    self.audio_play_records.put_nowait(record)  # 添加新的
                    with self.total_collected.get_lock():
                        self.total_collected.value += 1
                    return True
                except:
                    return False
            
        except Exception as e:
            logger.error(f"添加音频播放记录失败: {e}")
            return False
    
    def add_call_end_record(self, data: Dict[str, Any]) -> bool:
        """添加呼叫结束记录"""
        try:
            record = {
                'timestamp': datetime.now().isoformat(),
                'type': 'call_end',
                'data': data
            }
            
            # 使用非阻塞方式添加
            try:
                self.call_end_records.put_nowait(record)
                with self.total_collected.get_lock():
                    self.total_collected.value += 1
                return True
            except:
                # 队列满了，丢弃最旧的记录
                try:
                    self.call_end_records.get_nowait()  # 移除最旧的
                    self.call_end_records.put_nowait(record)  # 添加新的
                    with self.total_collected.get_lock():
                        self.total_collected.value += 1
                    return True
                except:
                    return False
            
        except Exception as e:
            logger.error(f"添加呼叫结束记录失败: {e}")
            return False
    
    def get_batch_data(self, max_records: int = 50) -> Dict[str, List[Dict[str, Any]]]:
        """获取批量数据"""
        batch_data = {
            'call_records': [],
            'audio_play_records': [],
            'call_end_records': []
        }
        
        # 获取呼叫记录
        for _ in range(max_records):
            try:
                record = self.call_records.get_nowait()
                batch_data['call_records'].append(record)
            except:
                break
        
        # 获取音频播放记录
        for _ in range(max_records):
            try:
                record = self.audio_play_records.get_nowait()
                batch_data['audio_play_records'].append(record)
            except:
                break
        
        # 获取呼叫结束记录
        for _ in range(max_records):
            try:
                record = self.call_end_records.get_nowait()
                batch_data['call_end_records'].append(record)
            except:
                break
        
        # 更新统计
        total_batch = len(batch_data['call_records']) + len(batch_data['audio_play_records']) + len(batch_data['call_end_records'])
        with self.total_processed.get_lock():
            self.total_processed.value += total_batch
        
        return batch_data
    
    def get_queue_sizes(self) -> Dict[str, int]:
        """获取队列大小"""
        return {
            'call_records': self.call_records.qsize(),
            'audio_play_records': self.audio_play_records.qsize(),
            'call_end_records': self.call_end_records.qsize(),
            'total': self.call_records.qsize() + self.audio_play_records.qsize() + self.call_end_records.qsize()
        }
    
    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        queue_sizes = self.get_queue_sizes()
        
        with self.total_collected.get_lock():
            total_collected = self.total_collected.value
        
        with self.total_processed.get_lock():
            total_processed = self.total_processed.value
        
        return {
            'total_collected': total_collected,
            'total_processed': total_processed,
            'current_queues': queue_sizes
        }
    
    def clear_all_data(self):
        """清空所有数据"""
        # 清空队列
        while not self.call_records.empty():
            try:
                self.call_records.get_nowait()
            except:
                break
        
        while not self.audio_play_records.empty():
            try:
                self.audio_play_records.get_nowait()
            except:
                break
        
        while not self.call_end_records.empty():
            try:
                self.call_end_records.get_nowait()
            except:
                break
        
        with self.total_collected.get_lock():
            self.total_collected.value = 0
        
        with self.total_processed.get_lock():
            self.total_processed.value = 0
        
        logger.info("所有数据已清空")

# 全局共享收集器实例
_global_shared_collector = None
_collector_lock = threading.Lock()

def get_global_shared_collector() -> SharedMemoryCollector:
    """获取全局共享收集器实例"""
    global _global_shared_collector
    if _global_shared_collector is None:
        with _collector_lock:
            if _global_shared_collector is None:
                _global_shared_collector = SharedMemoryCollector()
    return _global_shared_collector

def add_call_record_shared(data: Dict[str, Any]) -> bool:
    """添加呼叫记录到全局共享收集器"""
    collector = get_global_shared_collector()
    return collector.add_call_record(data)

def add_audio_play_record_shared(data: Dict[str, Any]) -> bool:
    """添加音频播放记录到全局共享收集器"""
    collector = get_global_shared_collector()
    return collector.add_audio_play_record(data)

def add_call_end_record_shared(data: Dict[str, Any]) -> bool:
    """添加呼叫结束记录到全局共享收集器"""
    collector = get_global_shared_collector()
    return collector.add_call_end_record(data)

def get_batch_data_shared(max_records: int = 50) -> Dict[str, List[Dict[str, Any]]]:
    """从全局共享收集器获取批量数据"""
    collector = get_global_shared_collector()
    return collector.get_batch_data(max_records)

def get_collector_stats_shared() -> Dict[str, Any]:
    """获取全局共享收集器统计信息"""
    collector = get_global_shared_collector()
    return collector.get_stats()
