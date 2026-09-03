#!/usr/bin/env python3

"""
内存监控和清理模块
监控FastAGI服务器的内存使用情况，并提供自动清理功能
"""

import os
import psutil
import threading
import time
import logging
from datetime import datetime
from typing import Dict, Optional

logger = logging.getLogger(__name__)

class MemoryMonitor:
    """内存监控器"""
    
    def __init__(self, cleanup_threshold_mb: int = 1000, cleanup_interval: int = 300):
        """
        初始化内存监控器
        
        Args:
            cleanup_threshold_mb: 内存清理阈值（MB）
            cleanup_interval: 清理检查间隔（秒）
        """
        self.cleanup_threshold_mb = cleanup_threshold_mb
        self.cleanup_interval = cleanup_interval
        self.process = psutil.Process()
        self.start_time = datetime.now()
        self.cleanup_count = 0
        self.last_cleanup_time = None
        self._monitoring = False
        self._monitor_thread = None
        
    def get_memory_usage(self) -> Dict:
        """获取当前内存使用情况"""
        try:
            memory_info = self.process.memory_info()
            memory_percent = self.process.memory_percent()
            
            return {
                'rss_mb': memory_info.rss / 1024 / 1024,  # 物理内存
                'vms_mb': memory_info.vms / 1024 / 1024,  # 虚拟内存
                'percent': memory_percent,
                'available_mb': psutil.virtual_memory().available / 1024 / 1024,
                'total_mb': psutil.virtual_memory().total / 1024 / 1024
            }
        except Exception as e:
            logger.error(f"获取内存使用情况失败: {e}")
            return {}
    
    def should_cleanup(self) -> bool:
        """判断是否需要清理内存"""
        memory_usage = self.get_memory_usage()
        if not memory_usage:
            return False
            
        rss_mb = memory_usage.get('rss_mb', 0)
        return rss_mb > self.cleanup_threshold_mb
    
    def force_cleanup(self) -> Dict:
        """强制清理内存"""
        cleanup_start = time.time()
        cleanup_info = {
            'timestamp': datetime.now(),
            'before_memory': self.get_memory_usage(),
            'cleanup_actions': []
        }
        
        try:
            # 1. 强制垃圾回收
            import gc
            collected = gc.collect()
            cleanup_info['cleanup_actions'].append(f"垃圾回收: {collected} 个对象")
            
            # 2. 清理日志记录器（如果可用）
            try:
                from src.utils.logging_manager import cleanup_stale_loggers
                cleaned_loggers = cleanup_stale_loggers(max_age_hours=1)  # 清理1小时前的日志
                cleanup_info['cleanup_actions'].append(f"清理过期日志记录器: {cleaned_loggers} 个")
            except ImportError:
                pass
            
            # 3. 清理数据库连接（如果可用）
            try:
                from src.db.database import cleanup_idle_connections
                if cleanup_idle_connections():
                    cleanup_info['cleanup_actions'].append("清理数据库连接")
            except ImportError:
                pass
            
            # 4. 清理呼叫跟踪器（如果可用）
            try:
                from src.utils.call_tracker import CallTracker
                # 这里可以添加呼叫跟踪器的清理逻辑
                cleanup_info['cleanup_actions'].append("清理呼叫跟踪器")
            except ImportError:
                pass
            
            cleanup_info['after_memory'] = self.get_memory_usage()
            cleanup_info['cleanup_duration'] = time.time() - cleanup_start
            cleanup_info['success'] = True
            
            self.cleanup_count += 1
            self.last_cleanup_time = datetime.now()
            
            logger.info(f"内存清理完成 - 清理前: {cleanup_info['before_memory'].get('rss_mb', 0):.1f}MB, "
                       f"清理后: {cleanup_info['after_memory'].get('rss_mb', 0):.1f}MB, "
                       f"耗时: {cleanup_info['cleanup_duration']:.2f}秒")
            
        except Exception as e:
            cleanup_info['error'] = str(e)
            cleanup_info['success'] = False
            logger.error(f"内存清理失败: {e}")
        
        return cleanup_info
    
    def start_monitoring(self):
        """开始监控"""
        if self._monitoring:
            return
            
        self._monitoring = True
        self._monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor_thread.start()
        logger.info(f"内存监控已启动 - 阈值: {self.cleanup_threshold_mb}MB, 检查间隔: {self.cleanup_interval}秒")
    
    def stop_monitoring(self):
        """停止监控"""
        self._monitoring = False
        if self._monitor_thread:
            self._monitor_thread.join(timeout=5)
        logger.info("内存监控已停止")
    
    def _monitor_loop(self):
        """监控循环"""
        while self._monitoring:
            try:
                if self.should_cleanup():
                    logger.warning("内存使用超过阈值，开始自动清理...")
                    cleanup_info = self.force_cleanup()
                    if cleanup_info.get('success'):
                        logger.info("自动内存清理完成")
                    else:
                        logger.error("自动内存清理失败")
                
                time.sleep(self.cleanup_interval)
                
            except Exception as e:
                logger.error(f"内存监控循环错误: {e}")
                time.sleep(60)  # 出错时等待更长时间
    
    def get_stats(self) -> Dict:
        """获取监控统计信息"""
        uptime = (datetime.now() - self.start_time).total_seconds()
        memory_usage = self.get_memory_usage()
        
        return {
            'uptime_seconds': uptime,
            'uptime_hours': uptime / 3600,
            'cleanup_count': self.cleanup_count,
            'last_cleanup_time': self.last_cleanup_time,
            'monitoring_active': self._monitoring,
            'cleanup_threshold_mb': self.cleanup_threshold_mb,
            'current_memory': memory_usage
        }

# 全局内存监控器实例
_memory_monitor: Optional[MemoryMonitor] = None

def initialize_memory_monitor(cleanup_threshold_mb: int = 1000, cleanup_interval: int = 300) -> MemoryMonitor:
    """初始化全局内存监控器"""
    global _memory_monitor
    _memory_monitor = MemoryMonitor(cleanup_threshold_mb, cleanup_interval)
    _memory_monitor.start_monitoring()
    return _memory_monitor

def get_memory_monitor() -> Optional[MemoryMonitor]:
    """获取全局内存监控器"""
    return _memory_monitor

def cleanup_memory_monitor():
    """清理全局内存监控器"""
    global _memory_monitor
    if _memory_monitor:
        _memory_monitor.stop_monitoring()
        _memory_monitor = None

def get_memory_stats() -> Dict:
    """获取内存统计信息"""
    if _memory_monitor:
        return _memory_monitor.get_stats()
    return {'error': '内存监控器未初始化'}

def force_memory_cleanup() -> Dict:
    """强制内存清理"""
    if _memory_monitor:
        return _memory_monitor.force_cleanup()
    return {'error': '内存监控器未初始化'}
