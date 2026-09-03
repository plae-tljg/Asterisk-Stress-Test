#!/usr/bin/env python3

"""
优化的内存数据收集器
移除文件锁和频繁的文件I/O，专注于内存操作
"""

import threading
import time
import queue
from datetime import datetime
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

class OptimizedMemoryCollector:
    """优化的内存数据收集器 - 纯内存操作，无文件I/O"""
    
    def __init__(self, max_memory_records=10000):
        """
        初始化优化的内存数据收集器
        
        Args:
            max_memory_records: 最大内存记录数
        """
        # 使用线程安全的队列
        self.call_records = queue.Queue(maxsize=max_memory_records)
        self.audio_play_records = queue.Queue(maxsize=max_memory_records)
        self.call_end_records = queue.Queue(maxsize=max_memory_records)
        
        # 统计信息
        self.total_collected = 0
        self.total_processed = 0
        self.lock = threading.Lock()  # 只用于统计信息
        
        logger.info(f"优化的内存数据收集器初始化完成，最大记录数: {max_memory_records}")
    
    def add_call_record(self, data: Dict[str, Any]) -> bool:
        """添加呼叫记录"""
        try:
            record = {
                'timestamp': datetime.now().isoformat(),
                'type': 'call_start',
                'data': data
            }
            
            # 使用非阻塞方式添加，如果队列满了就丢弃
            try:
                self.call_records.put_nowait(record)
                with self.lock:
                    self.total_collected += 1
                return True
            except queue.Full:
                # 队列满了，丢弃最旧的记录
                try:
                    self.call_records.get_nowait()  # 移除最旧的
                    self.call_records.put_nowait(record)  # 添加新的
                    with self.lock:
                        self.total_collected += 1
                    return True
                except queue.Empty:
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
            
            # 使用非阻塞方式添加，如果队列满了就丢弃
            try:
                self.audio_play_records.put_nowait(record)
                with self.lock:
                    self.total_collected += 1
                return True
            except queue.Full:
                # 队列满了，丢弃最旧的记录
                try:
                    self.audio_play_records.get_nowait()  # 移除最旧的
                    self.audio_play_records.put_nowait(record)  # 添加新的
                    with self.lock:
                        self.total_collected += 1
                    return True
                except queue.Empty:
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
            
            # 使用非阻塞方式添加，如果队列满了就丢弃
            try:
                self.call_end_records.put_nowait(record)
                with self.lock:
                    self.total_collected += 1
                return True
            except queue.Full:
                # 队列满了，丢弃最旧的记录
                try:
                    self.call_end_records.get_nowait()  # 移除最旧的
                    self.call_end_records.put_nowait(record)  # 添加新的
                    with self.lock:
                        self.total_collected += 1
                    return True
                except queue.Empty:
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
            except queue.Empty:
                break
        
        # 获取音频播放记录
        for _ in range(max_records):
            try:
                record = self.audio_play_records.get_nowait()
                batch_data['audio_play_records'].append(record)
            except queue.Empty:
                break
        
        # 获取呼叫结束记录
        for _ in range(max_records):
            try:
                record = self.call_end_records.get_nowait()
                batch_data['call_end_records'].append(record)
            except queue.Empty:
                break
        
        # 更新统计
        total_batch = len(batch_data['call_records']) + len(batch_data['audio_play_records']) + len(batch_data['call_end_records'])
        with self.lock:
            self.total_processed += total_batch
        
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
        
        with self.lock:
            return {
                'total_collected': self.total_collected,
                'total_processed': self.total_processed,
                'current_queues': queue_sizes
            }
    
    def clear_all_data(self):
        """清空所有数据"""
        # 清空队列
        while not self.call_records.empty():
            try:
                self.call_records.get_nowait()
            except queue.Empty:
                break
        
        while not self.audio_play_records.empty():
            try:
                self.audio_play_records.get_nowait()
            except queue.Empty:
                break
        
        while not self.call_end_records.empty():
            try:
                self.call_end_records.get_nowait()
            except queue.Empty:
                break
        
        with self.lock:
            self.total_collected = 0
            self.total_processed = 0
        
        logger.info("所有数据已清空")

# 全局数据收集器实例
_global_collector = None
_collector_lock = threading.Lock()

def get_global_collector() -> OptimizedMemoryCollector:
    """获取全局数据收集器实例"""
    global _global_collector
    if _global_collector is None:
        with _collector_lock:
            if _global_collector is None:
                _global_collector = OptimizedMemoryCollector()
    return _global_collector

def add_call_record(data: Dict[str, Any]) -> bool:
    """添加呼叫记录到全局收集器"""
    collector = get_global_collector()
    return collector.add_call_record(data)

def add_audio_play_record(data: Dict[str, Any]) -> bool:
    """添加音频播放记录到全局收集器"""
    collector = get_global_collector()
    return collector.add_audio_play_record(data)

def add_call_end_record(data: Dict[str, Any]) -> bool:
    """添加呼叫结束记录到全局收集器"""
    collector = get_global_collector()
    return collector.add_call_end_record(data)

def get_batch_data(max_records: int = 50) -> Dict[str, List[Dict[str, Any]]]:
    """从全局收集器获取批量数据"""
    collector = get_global_collector()
    return collector.get_batch_data(max_records)

def get_collector_stats() -> Dict[str, Any]:
    """获取全局收集器统计信息"""
    collector = get_global_collector()
    return collector.get_stats()
