#!/usr/bin/env python3

"""
控制台日志处理器
只显示警告和错误信息到控制台，减少控制台输出噪音
"""

import logging
import sys
from typing import Optional

class WarningErrorConsoleHandler(logging.StreamHandler):
    """只显示警告和错误信息的控制台处理器"""
    
    def __init__(self, stream=None):
        super().__init__(stream or sys.stderr)
        self.setLevel(logging.WARNING)  # 只处理WARNING及以上级别
        
    def emit(self, record):
        """只发出警告和错误级别的日志"""
        if record.levelno >= logging.WARNING:
            super().emit(record)

def setup_console_logging():
    """设置控制台日志记录，只显示警告和错误"""
    # 获取根日志记录器
    root_logger = logging.getLogger()
    
    # 移除现有的控制台处理器
    for handler in root_logger.handlers[:]:
        if isinstance(handler, logging.StreamHandler) and handler.stream in (sys.stdout, sys.stderr):
            root_logger.removeHandler(handler)
    
    # 添加新的警告/错误控制台处理器
    console_handler = WarningErrorConsoleHandler()
    console_handler.setLevel(logging.WARNING)
    
    # 设置格式器
    formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(message)s',
        datefmt='%H:%M:%S'
    )
    console_handler.setFormatter(formatter)
    
    # 添加到根日志记录器
    root_logger.addHandler(console_handler)
    
    return console_handler

def setup_filtered_logging(log_file_path: str, log_level: str = "DEBUG"):
    """设置过滤的日志记录系统"""
    # 获取根日志记录器
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, log_level.upper()))
    
    # 清除现有处理器
    root_logger.handlers.clear()
    
    # 1. 设置控制台处理器（只显示警告和错误）
    console_handler = setup_console_logging()
    
    # 2. 设置完整日志文件处理器
    file_handler = logging.FileHandler(log_file_path, encoding='utf-8')
    file_handler.setLevel(logging.DEBUG)
    
    file_formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    file_handler.setFormatter(file_formatter)
    root_logger.addHandler(file_handler)
    
    # 3. 设置警告/错误日志文件处理器
    warning_error_file = log_file_path.replace('.log', '_warnings_errors.log')
    warning_error_handler = logging.FileHandler(warning_error_file, encoding='utf-8')
    warning_error_handler.setLevel(logging.WARNING)
    warning_error_handler.setFormatter(file_formatter)
    root_logger.addHandler(warning_error_handler)
    
    return {
        'console_handler': console_handler,
        'file_handler': file_handler,
        'warning_error_handler': warning_error_handler,
        'warning_error_file': warning_error_file
    }

class FilteredLogger:
    """过滤的日志记录器包装类"""
    
    def __init__(self, logger_name: str):
        self.logger = logging.getLogger(logger_name)
    
    def debug(self, message):
        """DEBUG级别日志（只写入文件）"""
        self.logger.debug(message)
    
    def info(self, message):
        """INFO级别日志（只写入文件）"""
        self.logger.info(message)
    
    def warning(self, message):
        """WARNING级别日志（写入文件和控制台）"""
        self.logger.warning(message)
    
    def error(self, message):
        """ERROR级别日志（写入文件和控制台）"""
        self.logger.error(message)
    
    def critical(self, message):
        """CRITICAL级别日志（写入文件和控制台）"""
        self.logger.critical(message)
    
    def log_event(self, event_type: str, message: str):
        """记录事件（INFO级别）"""
        self.info(f"[{event_type}] {message}")
    
    def log_warning(self, event_type: str, message: str):
        """记录警告"""
        self.warning(f"[{event_type}] {message}")
    
    def log_error(self, event_type: str, message: str):
        """记录错误"""
        self.error(f"[{event_type}] {message}")

def get_filtered_logger(name: str) -> FilteredLogger:
    """获取过滤的日志记录器"""
    return FilteredLogger(name)
