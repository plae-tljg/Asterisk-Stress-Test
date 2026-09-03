#!/usr/bin/env python3

"""
改进的日志管理模块
支持按时间戳分组的文件夹结构和每个个体的单独日志文件
"""

import os
import logging
import threading
from datetime import datetime
from typing import Dict, Optional
import json

class IndividualLogger:
    """为每个呼叫创建单独的日志记录器"""
    
    def __init__(self, session_id: str, log_dir: str, channel: str, caller_info: dict):
        self.session_id = session_id
        self.channel = channel
        self.caller_info = caller_info
        self.log_dir = log_dir
        self.logger = None
        self.log_file_path = None
        self.created_time = datetime.now()  # 记录创建时间用于清理
        self._setup_logger()
    
    def _setup_logger(self):
        """设置个体日志记录器"""
        # 创建个体日志文件名 - 只使用callerid，不需要时间戳
        caller_num = self.caller_info.get('callerid_num', 'unknown')
        
        # 如果callerid是数字，直接使用；否则添加前缀
        if caller_num.isdigit():
            log_filename = f"{caller_num}.log"
            warning_error_filename = f"{caller_num}_warnings_errors.log"
        else:
            log_filename = f"call_{caller_num}.log"
            warning_error_filename = f"call_{caller_num}_warnings_errors.log"
        
        # 完整的日志文件路径
        self.log_file_path = os.path.join(self.log_dir, log_filename)
        self.warning_error_log_path = os.path.join(self.log_dir, warning_error_filename)
        
        # 创建个体日志记录器
        self.logger = logging.getLogger(f"individual_{self.session_id}")
        self.logger.setLevel(logging.DEBUG)
        
        # 清除现有的处理器
        self.logger.handlers.clear()
        
        # 创建完整日志文件处理器
        full_file_handler = logging.FileHandler(self.log_file_path, encoding='utf-8')
        full_file_handler.setLevel(logging.DEBUG)
        
        # 创建警告/错误日志文件处理器
        warning_error_handler = logging.FileHandler(self.warning_error_log_path, encoding='utf-8')
        warning_error_handler.setLevel(logging.WARNING)
        
        # 创建格式器
        formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        full_file_handler.setFormatter(formatter)
        warning_error_handler.setFormatter(formatter)
        
        # 添加处理器
        self.logger.addHandler(full_file_handler)
        self.logger.addHandler(warning_error_handler)
        
        # 记录呼叫开始信息
        self.logger.info("=" * 80)
        self.logger.info(f"呼叫开始 - 会话ID: {self.session_id}")
        self.logger.info(f"通道: {self.channel}")
        self.logger.info(f"呼叫者号码: {self.caller_info.get('callerid_num', 'unknown')}")
        self.logger.info(f"呼叫者姓名: {self.caller_info.get('callerid_name', 'unknown')}")
        self.logger.info(f"上下文: {self.caller_info.get('context', 'unknown')}")
        self.logger.info(f"分机: {self.caller_info.get('extension', 'unknown')}")
        self.logger.info(f"唯一ID: {self.caller_info.get('unique_id', 'unknown')}")
        self.logger.info("=" * 80)
    
    def log_event(self, event_type: str, message: str, **kwargs):
        """记录事件"""
        if self.logger:
            self.logger.info(f"[{event_type}] {message}")
            if kwargs:
                self.logger.debug(f"附加信息: {json.dumps(kwargs, ensure_ascii=False, indent=2)}")
    
    def log_error(self, event_type: str, message: str, error: str = None, **kwargs):
        """记录错误"""
        if self.logger:
            self.logger.error(f"[{event_type}] {message}")
            if error:
                self.logger.error(f"错误详情: {error}")
            if kwargs:
                self.logger.debug(f"附加信息: {json.dumps(kwargs, ensure_ascii=False, indent=2)}")
    
    def log_audio_play(self, audio_name: str, success: bool, error: str = None, **kwargs):
        """记录音频播放"""
        if self.logger:
            status = "成功" if success else "失败"
            self.logger.info(f"[音频播放] {audio_name} - {status}")
            if error:
                self.logger.error(f"播放错误: {error}")
            if kwargs:
                self.logger.debug(f"播放详情: {json.dumps(kwargs, ensure_ascii=False, indent=2)}")
    
    def log_call_end(self, status: str, duration: float = None, **kwargs):
        """记录呼叫结束"""
        if self.logger:
            self.logger.info("=" * 80)
            self.logger.info(f"呼叫结束 - 状态: {status}")
            if duration is not None:
                self.logger.info(f"总时长: {duration:.2f}秒")
            if kwargs:
                self.logger.info(f"结束信息: {json.dumps(kwargs, ensure_ascii=False, indent=2)}")
            self.logger.info("=" * 80)
    
    def close(self):
        """关闭日志记录器"""
        if self.logger:
            # 移除所有处理器
            for handler in self.logger.handlers[:]:
                handler.close()
                self.logger.removeHandler(handler)

class LoggingManager:
    """日志管理器 - 管理所有日志记录器"""
    
    def __init__(self, base_log_dir: str):
        self.base_log_dir = base_log_dir
        self.session_start_time = datetime.now()
        self.session_id = self.session_start_time.strftime("%Y%m%d_%H%M%S")
        
        # 创建会话日志目录
        self.session_log_dir = os.path.join(self.base_log_dir, f"session_{self.session_id}")
        os.makedirs(self.session_log_dir, exist_ok=True)
        
        # 存储所有个体日志记录器
        self.individual_loggers: Dict[str, IndividualLogger] = {}
        
        # 线程锁
        self._lock = threading.Lock()
        
        # 创建主日志记录器
        self._setup_main_logger()
    
    def _setup_main_logger(self):
        """设置主日志记录器"""
        # 主日志文件路径
        main_log_file = os.path.join(self.session_log_dir, f"main_{self.session_id}.log")
        warning_error_log_file = os.path.join(self.session_log_dir, f"warnings_errors_{self.session_id}.log")
        
        # 创建主日志记录器
        self.main_logger = logging.getLogger("main_session")
        self.main_logger.setLevel(logging.DEBUG)
        
        # 清除现有的处理器
        self.main_logger.handlers.clear()
        
        # 创建完整日志文件处理器
        full_file_handler = logging.FileHandler(main_log_file, encoding='utf-8')
        full_file_handler.setLevel(logging.DEBUG)
        
        # 创建警告/错误日志文件处理器
        warning_error_handler = logging.FileHandler(warning_error_log_file, encoding='utf-8')
        warning_error_handler.setLevel(logging.WARNING)
        
        # 创建格式器
        formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        full_file_handler.setFormatter(formatter)
        warning_error_handler.setFormatter(formatter)
        
        # 添加处理器
        self.main_logger.addHandler(full_file_handler)
        self.main_logger.addHandler(warning_error_handler)
        
        # 记录会话开始信息
        self.main_logger.info("=" * 100)
        self.main_logger.info(f"FastAGI会话开始 - 会话ID: {self.session_id}")
        self.main_logger.info(f"会话开始时间: {self.session_start_time}")
        self.main_logger.info(f"日志目录: {self.session_log_dir}")
        self.main_logger.info(f"完整日志: {main_log_file}")
        self.main_logger.info(f"警告/错误日志: {warning_error_log_file}")
        self.main_logger.info("=" * 100)
    
    def create_individual_logger(self, channel: str, caller_info: dict) -> IndividualLogger:
        """为特定呼叫创建个体日志记录器"""
        with self._lock:
            if channel not in self.individual_loggers:
                individual_logger = IndividualLogger(
                    self.session_id, 
                    self.session_log_dir, 
                    channel, 
                    caller_info
                )
                self.individual_loggers[channel] = individual_logger
                
                # 在主日志中记录新呼叫
                self.main_logger.info(f"创建个体日志记录器 - 通道: {channel}, "
                                    f"呼叫者: {caller_info.get('callerid_num', 'unknown')}")
                
                return individual_logger
            else:
                return self.individual_loggers[channel]
    
    def get_individual_logger(self, channel: str) -> Optional[IndividualLogger]:
        """获取个体日志记录器"""
        with self._lock:
            return self.individual_loggers.get(channel)
    
    def remove_individual_logger(self, channel: str):
        """移除个体日志记录器"""
        with self._lock:
            if channel in self.individual_loggers:
                individual_logger = self.individual_loggers[channel]
                individual_logger.close()
                del self.individual_loggers[channel]
                
                # 在主日志中记录呼叫结束
                self.main_logger.info(f"移除个体日志记录器 - 通道: {channel}")
    
    def cleanup_stale_loggers(self, max_age_hours: int = 24):
        """清理超过指定时间的日志记录器"""
        with self._lock:
            current_time = datetime.now()
            stale_channels = []
            
            for channel, logger in self.individual_loggers.items():
                # 检查日志记录器是否超过最大年龄
                if hasattr(logger, 'created_time'):
                    age_hours = (current_time - logger.created_time).total_seconds() / 3600
                    if age_hours > max_age_hours:
                        stale_channels.append(channel)
            
            # 清理过期的日志记录器
            for channel in stale_channels:
                self.main_logger.warning(f"清理过期日志记录器 - 通道: {channel}")
                individual_logger = self.individual_loggers[channel]
                individual_logger.close()
                del self.individual_loggers[channel]
            
            return len(stale_channels)
    
    def get_logger_stats(self) -> dict:
        """获取日志记录器统计信息"""
        with self._lock:
            return {
                'total_loggers': len(self.individual_loggers),
                'logger_channels': list(self.individual_loggers.keys()),
                'session_id': self.session_id,
                'session_duration': (datetime.now() - self.session_start_time).total_seconds()
            }
    
    def log_main_event(self, level: str, message: str, **kwargs):
        """在主日志中记录事件"""
        if hasattr(self.main_logger, level.lower()):
            getattr(self.main_logger, level.lower())(message)
            if kwargs:
                self.main_logger.debug(f"附加信息: {json.dumps(kwargs, ensure_ascii=False, indent=2)}")
    
    def get_session_info(self) -> dict:
        """获取会话信息"""
        return {
            'session_id': self.session_id,
            'session_start_time': self.session_start_time,
            'session_log_dir': self.session_log_dir,
            'active_loggers': len(self.individual_loggers),
            'logger_channels': list(self.individual_loggers.keys())
        }
    
    def close_session(self):
        """关闭会话，清理所有日志记录器"""
        with self._lock:
            # 记录会话结束
            session_duration = (datetime.now() - self.session_start_time).total_seconds()
            self.main_logger.info("=" * 100)
            self.main_logger.info(f"FastAGI会话结束 - 会话ID: {self.session_id}")
            self.main_logger.info(f"会话持续时间: {session_duration:.2f}秒")
            self.main_logger.info(f"总呼叫数: {len(self.individual_loggers)}")
            self.main_logger.info("=" * 100)
            
            # 关闭所有个体日志记录器
            for channel, individual_logger in self.individual_loggers.items():
                individual_logger.close()
            
            # 清空字典
            self.individual_loggers.clear()
            
            # 关闭主日志记录器
            for handler in self.main_logger.handlers[:]:
                handler.close()
                self.main_logger.removeHandler(handler)

# 全局日志管理器实例
_logging_manager: Optional[LoggingManager] = None

def initialize_logging_manager(base_log_dir: str) -> LoggingManager:
    """初始化全局日志管理器"""
    global _logging_manager
    _logging_manager = LoggingManager(base_log_dir)
    return _logging_manager

def get_logging_manager() -> Optional[LoggingManager]:
    """获取全局日志管理器"""
    return _logging_manager

def cleanup_logging_manager():
    """清理全局日志管理器"""
    global _logging_manager
    if _logging_manager:
        _logging_manager.close_session()
        _logging_manager = None

def get_logging_manager_stats() -> dict:
    """获取日志管理器统计信息"""
    global _logging_manager
    if _logging_manager:
        return _logging_manager.get_logger_stats()
    return {'total_loggers': 0, 'logger_channels': [], 'session_id': None, 'session_duration': 0}

def cleanup_stale_loggers(max_age_hours: int = 24) -> int:
    """清理过期的日志记录器"""
    global _logging_manager
    if _logging_manager:
        return _logging_manager.cleanup_stale_loggers(max_age_hours)
    return 0
