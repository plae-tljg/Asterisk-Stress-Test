#!/usr/bin/env python3

"""
内存数据收集器
使用线程安全的数据结构收集数据库操作，避免网络开销
"""

import threading
import time
import json
import os
import fcntl
from collections import deque
from datetime import datetime
from typing import List, Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

class MemoryDataCollector:
    """内存数据收集器 - 线程安全的数据收集和批量处理"""
    
    def __init__(self, max_memory_records=1000, backup_file=None):
        """
        初始化内存数据收集器
        
        Args:
            max_memory_records: 最大内存记录数，超过此数量会触发备份
            backup_file: 备份文件路径
        """
        # 数据队列
        self.call_records = deque()
        self.audio_play_records = deque()
        self.call_end_records = deque()
        
        # 线程锁
        self.lock = threading.Lock()
        
        # 配置
        self.max_memory_records = max_memory_records
        self.backup_file = backup_file or "data_backup.json"
        self.shared_file = "memory_collector_shared.json"
        self.lock_file = "memory_collector.lock"
        
        # 统计信息
        self.total_collected = 0
        self.total_processed = 0
        self.last_backup_time = time.time()
        
        # 启动时从备份文件恢复数据
        self._load_from_backup()
        
        # 初始化共享文件
        self._init_shared_file()
        
        logger.info(f"内存数据收集器初始化完成，最大记录数: {max_memory_records}")
    
    def add_call_record(self, data: Dict[str, Any]) -> bool:
        """添加呼叫记录"""
        try:
            with self.lock:
                self.call_records.append({
                    'timestamp': datetime.now().isoformat(),
                    'type': 'call_start',
                    'data': data
                })
                self.total_collected += 1
                
                # 检查是否需要备份
                backup_needed = self._should_backup()
                
                logger.debug(f"添加呼叫记录: {data.get('channel', 'Unknown')}")
                
                # 在锁外执行备份，避免死锁
                if backup_needed:
                    self._backup_to_file()
            
            # 写入共享文件（进程间通信）
            self._write_to_shared_file('call_records', data)
            
            return True
                
        except Exception as e:
            logger.error(f"添加呼叫记录失败: {e}")
            return False
    
    def add_audio_play_record(self, data: Dict[str, Any]) -> bool:
        """添加音频播放记录"""
        try:
            with self.lock:
                self.audio_play_records.append({
                    'timestamp': datetime.now().isoformat(),
                    'type': 'audio_play',
                    'data': data
                })
                self.total_collected += 1
                
                # 检查是否需要备份
                backup_needed = self._should_backup()
                
                logger.debug(f"添加音频播放记录: {data.get('channel', 'Unknown')}")
                
                # 在锁外执行备份，避免死锁
                if backup_needed:
                    self._backup_to_file()
            
            # 写入共享文件（进程间通信）
            self._write_to_shared_file('audio_play_records', data)
            
            return True
                
        except Exception as e:
            logger.error(f"添加音频播放记录失败: {e}")
            return False
    
    def add_call_end_record(self, data: Dict[str, Any]) -> bool:
        """添加呼叫结束记录"""
        try:
            with self.lock:
                self.call_end_records.append({
                    'timestamp': datetime.now().isoformat(),
                    'type': 'call_end',
                    'data': data
                })
                self.total_collected += 1
                
                # 检查是否需要备份
                backup_needed = self._should_backup()
                
                logger.debug(f"添加呼叫结束记录: {data.get('channel', 'Unknown')}")
                
                # 在锁外执行备份，避免死锁
                if backup_needed:
                    self._backup_to_file()
            
            # 写入共享文件（进程间通信）
            self._write_to_shared_file('call_end_records', data)
            
            return True
                
        except Exception as e:
            logger.error(f"添加呼叫结束记录失败: {e}")
            return False
    
    def get_batch_data(self, max_records: int = 50) -> Dict[str, List[Dict[str, Any]]]:
        """获取批量数据"""
        # 首先尝试从共享文件读取（进程间通信）
        shared_data = self._read_from_shared_file(max_records)
        
        # 如果共享文件有数据，直接返回
        total_shared = len(shared_data['call_records']) + len(shared_data['audio_play_records']) + len(shared_data['call_end_records'])
        if total_shared > 0:
            logger.debug(f"从共享文件获取批量数据: 呼叫={len(shared_data['call_records'])}, "
                        f"音频={len(shared_data['audio_play_records'])}, "
                        f"结束={len(shared_data['call_end_records'])}")
            return shared_data
        
        # 如果共享文件没有数据，从内存队列获取
        with self.lock:
            batch_data = {
                'call_records': [],
                'audio_play_records': [],
                'call_end_records': []
            }
            
            # 获取呼叫记录
            call_count = min(max_records, len(self.call_records))
            for _ in range(call_count):
                if self.call_records:
                    batch_data['call_records'].append(self.call_records.popleft())
            
            # 获取音频播放记录
            audio_count = min(max_records, len(self.audio_play_records))
            for _ in range(audio_count):
                if self.audio_play_records:
                    batch_data['audio_play_records'].append(self.audio_play_records.popleft())
            
            # 获取呼叫结束记录
            end_count = min(max_records, len(self.call_end_records))
            for _ in range(end_count):
                if self.call_end_records:
                    batch_data['call_end_records'].append(self.call_end_records.popleft())
            
            # 更新统计
            total_batch = len(batch_data['call_records']) + len(batch_data['audio_play_records']) + len(batch_data['call_end_records'])
            self.total_processed += total_batch
            
            logger.debug(f"从内存队列获取批量数据: 呼叫={len(batch_data['call_records'])}, "
                        f"音频={len(batch_data['audio_play_records'])}, "
                        f"结束={len(batch_data['call_end_records'])}")
            
            return batch_data
    
    def get_queue_sizes(self) -> Dict[str, int]:
        """获取队列大小"""
        with self.lock:
            return {
                'call_records': len(self.call_records),
                'audio_play_records': len(self.audio_play_records),
                'call_end_records': len(self.call_end_records),
                'total': len(self.call_records) + len(self.audio_play_records) + len(self.call_end_records)
            }
    
    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        with self.lock:
            # 直接计算队列大小，避免嵌套锁
            queue_sizes = {
                'call_records': len(self.call_records),
                'audio_play_records': len(self.audio_play_records),
                'call_end_records': len(self.call_end_records),
                'total': len(self.call_records) + len(self.audio_play_records) + len(self.call_end_records)
            }
            
            return {
                'total_collected': self.total_collected,
                'total_processed': self.total_processed,
                'current_queues': queue_sizes,
                'last_backup_time': self.last_backup_time,
                'backup_file': self.backup_file
            }
    
    def _should_backup(self) -> bool:
        """检查是否需要备份"""
        total_records = len(self.call_records) + len(self.audio_play_records) + len(self.call_end_records)
        time_since_backup = time.time() - self.last_backup_time
        
        # 记录数超过阈值或超过5分钟未备份
        return total_records >= self.max_memory_records or time_since_backup > 300
    
    def _backup_to_file(self):
        """备份数据到文件"""
        try:
            backup_data = {
                'timestamp': datetime.now().isoformat(),
                'call_records': list(self.call_records),
                'audio_play_records': list(self.audio_play_records),
                'call_end_records': list(self.call_end_records),
                'stats': {
                    'total_collected': self.total_collected,
                    'total_processed': self.total_processed
                }
            }
            
            with open(self.backup_file, 'w', encoding='utf-8') as f:
                json.dump(backup_data, f, ensure_ascii=False, indent=2)
            
            self.last_backup_time = time.time()
            logger.info(f"数据已备份到文件: {self.backup_file}")
            
        except Exception as e:
            logger.error(f"备份数据失败: {e}")
    
    def _load_from_backup(self):
        """从备份文件恢复数据"""
        try:
            if not os.path.exists(self.backup_file):
                logger.info("备份文件不存在，跳过恢复")
                return
            
            with open(self.backup_file, 'r', encoding='utf-8') as f:
                backup_data = json.load(f)
            
            # 恢复数据
            self.call_records.extend(backup_data.get('call_records', []))
            self.audio_play_records.extend(backup_data.get('audio_play_records', []))
            self.call_end_records.extend(backup_data.get('call_end_records', []))
            
            # 恢复统计信息
            stats = backup_data.get('stats', {})
            self.total_collected = stats.get('total_collected', 0)
            self.total_processed = stats.get('total_processed', 0)
            
            logger.info(f"从备份文件恢复数据: 呼叫={len(self.call_records)}, "
                       f"音频={len(self.audio_play_records)}, "
                       f"结束={len(self.call_end_records)}")
            
            # 恢复后删除备份文件
            os.remove(self.backup_file)
            logger.info("备份文件已删除")
            
        except Exception as e:
            logger.error(f"从备份文件恢复数据失败: {e}")
    
    def clear_all_data(self):
        """清空所有数据"""
        with self.lock:
            self.call_records.clear()
            self.audio_play_records.clear()
            self.call_end_records.clear()
            logger.info("所有数据已清空")
    
    def force_backup(self):
        """强制备份"""
        with self.lock:
            self._backup_to_file()
    
    def _init_shared_file(self):
        """初始化共享文件"""
        try:
            if not os.path.exists(self.shared_file):
                initial_data = {
                    'call_records': [],
                    'audio_play_records': [],
                    'call_end_records': [],
                    'total_collected': 0,
                    'total_processed': 0,
                    'last_update': time.time()
                }
                with open(self.shared_file, 'w', encoding='utf-8') as f:
                    json.dump(initial_data, f, ensure_ascii=False, indent=2)
                logger.debug(f"初始化共享文件: {self.shared_file}")
        except Exception as e:
            logger.error(f"初始化共享文件失败: {e}")
    
    def _write_to_shared_file(self, data_type: str, data: Dict[str, Any]):
        """写入数据到共享文件"""
        try:
            # 使用文件锁确保进程间同步
            with open(self.lock_file, 'w') as lock_f:
                fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
                
                # 读取现有数据
                if os.path.exists(self.shared_file):
                    with open(self.shared_file, 'r', encoding='utf-8') as f:
                        shared_data = json.load(f)
                else:
                    shared_data = {
                        'call_records': [],
                        'audio_play_records': [],
                        'call_end_records': [],
                        'total_collected': 0,
                        'total_processed': 0,
                        'last_update': time.time()
                    }
                
                # 添加新数据
                record = {
                    'timestamp': datetime.now().isoformat(),
                    'type': data_type,
                    'data': data
                }
                shared_data[data_type].append(record)
                shared_data['total_collected'] += 1
                shared_data['last_update'] = time.time()
                
                # 写入文件
                with open(self.shared_file, 'w', encoding='utf-8') as f:
                    json.dump(shared_data, f, ensure_ascii=False, indent=2)
                
                logger.debug(f"数据已写入共享文件: {data_type}")
                
        except Exception as e:
            logger.error(f"写入共享文件失败: {e}")
    
    def _read_from_shared_file(self, max_records: int = 50) -> Dict[str, List[Dict[str, Any]]]:
        """从共享文件读取数据"""
        try:
            if not os.path.exists(self.shared_file):
                return {
                    'call_records': [],
                    'audio_play_records': [],
                    'call_end_records': []
                }
            
            # 使用文件锁确保进程间同步
            with open(self.lock_file, 'w') as lock_f:
                fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
                
                with open(self.shared_file, 'r', encoding='utf-8') as f:
                    shared_data = json.load(f)
                
                batch_data = {
                    'call_records': [],
                    'audio_play_records': [],
                    'call_end_records': []
                }
                
                # 获取批量数据
                for data_type in ['call_records', 'audio_play_records', 'call_end_records']:
                    records = shared_data.get(data_type, [])
                    count = min(max_records, len(records))
                    batch_data[data_type] = records[:count]
                    shared_data[data_type] = records[count:]
                
                # 更新统计
                total_batch = len(batch_data['call_records']) + len(batch_data['audio_play_records']) + len(batch_data['call_end_records'])
                shared_data['total_processed'] += total_batch
                shared_data['last_update'] = time.time()
                
                # 写回文件
                with open(self.shared_file, 'w', encoding='utf-8') as f:
                    json.dump(shared_data, f, ensure_ascii=False, indent=2)
                
                logger.debug(f"从共享文件读取批量数据: 呼叫={len(batch_data['call_records'])}, "
                           f"音频={len(batch_data['audio_play_records'])}, "
                           f"结束={len(batch_data['call_end_records'])}")
                
                return batch_data
                
        except Exception as e:
            logger.error(f"从共享文件读取数据失败: {e}")
            return {
                'call_records': [],
                'audio_play_records': [],
                'call_end_records': []
            }

# 全局数据收集器实例
_global_collector = None
_collector_lock = threading.Lock()

def get_global_collector() -> MemoryDataCollector:
    """获取全局数据收集器实例"""
    global _global_collector
    if _global_collector is None:
        with _collector_lock:
            if _global_collector is None:
                _global_collector = MemoryDataCollector()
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
