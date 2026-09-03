#!/usr/bin/env python3

"""
Database module for FastAGI server
Handles all PostgreSQL operations
"""

import psycopg2
from psycopg2 import Error, pool
import logging
import threading
import time

logger = logging.getLogger(__name__)

# Import configuration
from src.utils.config import get_db_config

# --- PostgreSQL Database Configuration ---
DB_CONFIG = get_db_config()

# 全局连接池
_connection_pool = None
_pool_lock = threading.Lock()

def get_connection_pool():
    """获取全局数据库连接池"""
    global _connection_pool
    if _connection_pool is None:
        with _pool_lock:
            if _connection_pool is None:
                try:
                    logger.info("创建数据库连接池...")
                    _connection_pool = psycopg2.pool.ThreadedConnectionPool(
                        **DB_CONFIG
                    )
                    logger.info(f"数据库连接池创建成功: 最小连接数={DB_CONFIG['minconn']}, 最大连接数={DB_CONFIG['maxconn']}")
                except Exception as e:
                    logger.error(f"创建数据库连接池失败: {e}")
                    raise
    return _connection_pool

def close_connection_pool():
    """关闭全局数据库连接池"""
    global _connection_pool
    if _connection_pool:
        with _pool_lock:
            if _connection_pool:
                logger.info("关闭数据库连接池...")
                _connection_pool.closeall()
                _connection_pool = None
                logger.info("数据库连接池已关闭")

# 这个文件现在只包含连接池管理功能
# 其他数据库操作已移动到相应的模块中

def execute_db_operation(operation_func, *args, **kwargs):
    """执行数据库操作的辅助函数，自动管理连接"""
    connection = None
    pool = None
    try:
        # 从连接池获取临时连接
        pool = get_connection_pool()
        connection = pool.getconn()
        
        # 执行数据库操作
        return operation_func(connection, *args, **kwargs)
        
    except Exception as e:
        logger.error(f"数据库操作失败: {e}")
        return None
    finally:
        # 将连接归还到连接池
        if connection and pool:
            try:
                pool.putconn(connection)
            except Exception as e:
                logger.error(f"归还数据库连接失败: {e}")
                # 如果归还失败，尝试关闭连接
                try:
                    connection.close()
                except:
                    pass

def get_pool_stats():
    """获取连接池统计信息"""
    global _connection_pool
    if _connection_pool:
        try:
            return {
                'minconn': _connection_pool.minconn,
                'maxconn': _connection_pool.maxconn,
                'closed': _connection_pool.closed
            }
        except:
            return {'error': '无法获取连接池统计信息'}
    return {'error': '连接池未初始化'}

def cleanup_idle_connections():
    """清理空闲连接"""
    global _connection_pool
    if _connection_pool and not _connection_pool.closed:
        try:
            # 强制关闭所有空闲连接
            _connection_pool.closeall()
            logger.info("已清理所有数据库连接")
            return True
        except Exception as e:
            logger.error(f"清理数据库连接失败: {e}")
            return False
    return False
