#!/usr/bin/env python3

"""
音频播放调试模块
处理音频播放的调试记录和统计
"""

import logging
from datetime import datetime

logger = logging.getLogger(__name__)

# 常量定义
MAX_AUDIO_ROUNDS = 5
AUDIO_FIELD_TYPES = ['played', 'file', 'success', 'error', 'play_time']

def _execute_db_operation(connection, operation_name, sql, params=None):
    """执行数据库操作的通用函数"""
    try:
        cursor = connection.cursor()
        cursor.execute(sql, params or ())
        connection.commit()
        cursor.close()
        logger.info(f"Successfully executed {operation_name}")
        return True
    except Exception as e:
        logger.error(f"Failed to execute {operation_name}: {e}")
        return False

def create_audio_debug_table(connection):
    """创建音频播放调试表"""
    try:
        logger.info("Creating audio debug table...")
        cursor = connection.cursor()
        
        # 生成音频字段定义
        audio_fields = []
        for i in range(1, MAX_AUDIO_ROUNDS + 1):
            audio_fields.extend([
                f"audio{i}_played BOOLEAN DEFAULT FALSE",
                f"audio{i}_file VARCHAR(255)",
                f"audio{i}_success BOOLEAN DEFAULT FALSE",
                f"audio{i}_error TEXT",
                f"audio{i}_play_time TIMESTAMP"
            ])
        
        # 创建音频播放调试表
        create_table_sql = f"""
            CREATE TABLE IF NOT EXISTS audio_play_debug (
                id SERIAL PRIMARY KEY,
                channel_id VARCHAR(100) NOT NULL,
                unique_id VARCHAR(100) NOT NULL,
                caller_num VARCHAR(50),
                caller_name VARCHAR(100),
                {', '.join(audio_fields)},
                call_start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                call_end_time TIMESTAMP,
                total_duration DECIMAL(10,2),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """
        
        cursor.execute(create_table_sql)
        connection.commit()
        cursor.close()
        
        logger.info("Audio debug table created successfully")
        return True
        
    except Exception as e:
        logger.error(f"Failed to create audio debug table: {e}")
        return False

def record_audio_play_debug(connection, channel_id, unique_id, caller_num, caller_name, 
                           round_num, audio_file, success=True, error=None, play_time=None):
    """记录音频播放调试信息"""
    try:
        logger.info(f"Recording audio play debug: {channel_id}, round {round_num}, file {audio_file}")
        cursor = connection.cursor()
        
        # 如果没有提供时间，使用当前时间
        if play_time is None:
            play_time = datetime.now()
        
        # 验证round_num范围
        if round_num < 1 or round_num > MAX_AUDIO_ROUNDS:
            logger.error(f"Invalid round_num: {round_num}. Must be between 1 and {MAX_AUDIO_ROUNDS}.")
            return False
        
        # 检查是否已存在记录
        check_sql = "SELECT id FROM audio_play_debug WHERE channel_id = %s AND unique_id = %s"
        cursor.execute(check_sql, (channel_id, unique_id))
        existing_record = cursor.fetchone()
        
        # 生成字段名前缀
        audio_prefix = f"audio{round_num}"
        
        if existing_record:
            # 更新现有记录
            record_id = existing_record[0]
            update_sql = f"""
                UPDATE audio_play_debug SET 
                    {audio_prefix}_played = %s,
                    {audio_prefix}_file = %s,
                    {audio_prefix}_success = %s,
                    {audio_prefix}_error = %s,
                    {audio_prefix}_play_time = %s
                WHERE id = %s
            """
            cursor.execute(update_sql, (success, audio_file, success, error, play_time, record_id))
        else:
            # 创建新记录
            insert_sql = f"""
                INSERT INTO audio_play_debug (
                    channel_id, unique_id, caller_num, caller_name,
                    {audio_prefix}_played, {audio_prefix}_file, {audio_prefix}_success, 
                    {audio_prefix}_error, {audio_prefix}_play_time
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            cursor.execute(insert_sql, (channel_id, unique_id, caller_num, caller_name, 
                                       success, audio_file, success, error, play_time))
        
        connection.commit()
        cursor.close()
        
        logger.info(f"Successfully recorded audio play debug: {channel_id}, round {round_num}, time: {play_time}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to record audio play debug: {e}")
        return False

def update_call_end_debug(connection, channel_id, unique_id, call_end_time, total_duration):
    """更新呼叫结束时间到调试表"""
    logger.info(f"Updating call end debug: {channel_id}")
    
    update_sql = """
        UPDATE audio_play_debug SET 
            call_end_time = %s,
            total_duration = %s
        WHERE channel_id = %s AND unique_id = %s
    """
    
    return _execute_db_operation(
        connection, 
        f"call end debug update for {channel_id}",
        update_sql, 
        (call_end_time, total_duration, channel_id, unique_id)
    )
