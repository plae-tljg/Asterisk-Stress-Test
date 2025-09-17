#!/usr/bin/env python3

"""
音频播放调试模块
处理音频播放的调试记录和统计
"""

import logging
from datetime import datetime

logger = logging.getLogger(__name__)

def create_audio_debug_table(connection):
    """创建音频播放调试表"""
    try:
        logger.info("Creating audio debug table...")
        cursor = connection.cursor()
        
        # 创建音频播放调试表
        create_table_sql = """
            CREATE TABLE IF NOT EXISTS audio_play_debug (
                id SERIAL PRIMARY KEY,
                channel_id VARCHAR(100) NOT NULL,
                unique_id VARCHAR(100) NOT NULL,
                caller_num VARCHAR(50),
                caller_name VARCHAR(100),
                audio1_played BOOLEAN DEFAULT FALSE,
                audio2_played BOOLEAN DEFAULT FALSE,
                audio3_played BOOLEAN DEFAULT FALSE,
                audio1_file VARCHAR(255),
                audio2_file VARCHAR(255),
                audio3_file VARCHAR(255),
                audio1_success BOOLEAN DEFAULT FALSE,
                audio2_success BOOLEAN DEFAULT FALSE,
                audio3_success BOOLEAN DEFAULT FALSE,
                audio1_error TEXT,
                audio2_error TEXT,
                audio3_error TEXT,
                audio1_play_time TIMESTAMP,
                audio2_play_time TIMESTAMP,
                audio3_play_time TIMESTAMP,
                call_start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                call_end_time TIMESTAMP,
                total_duration INTEGER,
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
        
        # 检查是否已存在记录
        check_sql = "SELECT id FROM audio_play_debug WHERE channel_id = %s AND unique_id = %s"
        cursor.execute(check_sql, (channel_id, unique_id))
        existing_record = cursor.fetchone()
        
        if existing_record:
            # 更新现有记录
            record_id = existing_record[0]
            if round_num == 1:
                update_sql = """
                    UPDATE audio_play_debug SET 
                        audio1_played = TRUE,
                        audio1_file = %s,
                        audio1_success = %s,
                        audio1_error = %s,
                        audio1_play_time = %s
                    WHERE id = %s
                """
                cursor.execute(update_sql, (audio_file, success, error, play_time, record_id))
            elif round_num == 2:
                update_sql = """
                    UPDATE audio_play_debug SET 
                        audio2_played = TRUE,
                        audio2_file = %s,
                        audio2_success = %s,
                        audio2_error = %s,
                        audio2_play_time = %s
                    WHERE id = %s
                """
                cursor.execute(update_sql, (audio_file, success, error, play_time, record_id))
            elif round_num == 3:
                update_sql = """
                    UPDATE audio_play_debug SET 
                        audio3_played = TRUE,
                        audio3_file = %s,
                        audio3_success = %s,
                        audio3_error = %s,
                        audio3_play_time = %s
                    WHERE id = %s
                """
                cursor.execute(update_sql, (audio_file, success, error, play_time, record_id))
        else:
            # 创建新记录
            if round_num == 1:
                insert_sql = """
                    INSERT INTO audio_play_debug (
                        channel_id, unique_id, caller_num, caller_name,
                        audio1_played, audio1_file, audio1_success, audio1_error, audio1_play_time
                    ) VALUES (%s, %s, %s, %s, TRUE, %s, %s, %s, %s)
                """
                cursor.execute(insert_sql, (channel_id, unique_id, caller_num, caller_name, 
                                           audio_file, success, error, play_time))
            elif round_num == 2:
                insert_sql = """
                    INSERT INTO audio_play_debug (
                        channel_id, unique_id, caller_num, caller_name,
                        audio2_played, audio2_file, audio2_success, audio2_error, audio2_play_time
                    ) VALUES (%s, %s, %s, %s, TRUE, %s, %s, %s, %s)
                """
                cursor.execute(insert_sql, (channel_id, unique_id, caller_num, caller_name, 
                                           audio_file, success, error, play_time))
            elif round_num == 3:
                insert_sql = """
                    INSERT INTO audio_play_debug (
                        channel_id, unique_id, caller_num, caller_name,
                        audio3_played, audio3_file, audio3_success, audio3_error, audio3_play_time
                    ) VALUES (%s, %s, %s, %s, TRUE, %s, %s, %s, %s)
                """
                cursor.execute(insert_sql, (channel_id, unique_id, caller_num, caller_name, 
                                           audio_file, success, error, play_time))
        
        connection.commit()
        cursor.close()
        
        logger.info(f"Successfully recorded audio play debug: {channel_id}, round {round_num}, time: {play_time}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to record audio play debug: {e}")
        return False

def update_call_end_debug(connection, channel_id, unique_id, call_end_time, total_duration):
    """更新呼叫结束时间到调试表"""
    try:
        logger.info(f"Updating call end debug: {channel_id}")
        cursor = connection.cursor()
        
        update_sql = """
            UPDATE audio_play_debug SET 
                call_end_time = %s,
                total_duration = %s
            WHERE channel_id = %s AND unique_id = %s
        """
        cursor.execute(update_sql, (call_end_time, total_duration, channel_id, unique_id))
        connection.commit()
        cursor.close()
        
        logger.info(f"Successfully updated call end debug: {channel_id}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to update call end debug: {e}")
        return False

def get_audio_debug_stats(connection):
    """获取音频播放调试统计"""
    try:
        logger.info("Getting audio debug statistics...")
        cursor = connection.cursor()
        
        stats_sql = """
            SELECT 
                COUNT(*) as total_calls,
                COUNT(CASE WHEN audio1_played = TRUE THEN 1 END) as audio1_played_count,
                COUNT(CASE WHEN audio2_played = TRUE THEN 1 END) as audio2_played_count,
                COUNT(CASE WHEN audio3_played = TRUE THEN 1 END) as audio3_played_count,
                COUNT(CASE WHEN audio1_success = TRUE THEN 1 END) as audio1_success_count,
                COUNT(CASE WHEN audio2_success = TRUE THEN 1 END) as audio2_success_count,
                COUNT(CASE WHEN audio3_success = TRUE THEN 1 END) as audio3_success_count,
                COUNT(CASE WHEN audio1_played = TRUE AND audio2_played = TRUE AND audio3_played = TRUE THEN 1 END) as all_audio_played_count
            FROM audio_play_debug
        """
        
        cursor.execute(stats_sql)
        result = cursor.fetchone()
        cursor.close()
        
        if result:
            stats = {
                'total_calls': result[0],
                'audio1_played': result[1],
                'audio2_played': result[2],
                'audio3_played': result[3],
                'audio1_success': result[4],
                'audio2_success': result[5],
                'audio3_success': result[6],
                'all_audio_played': result[7]
            }
            logger.info(f"Audio debug statistics: {stats}")
            return stats
        else:
            return None
            
    except Exception as e:
        logger.error(f"Failed to get audio debug statistics: {e}")
        return None

def get_audio_timing_stats(connection):
    """获取音频播放时间统计"""
    try:
        logger.info("Getting audio timing statistics...")
        cursor = connection.cursor()
        
        timing_sql = """
            SELECT 
                channel_id,
                caller_name,
                audio1_play_time,
                audio2_play_time,
                audio3_play_time,
                call_start_time,
                call_end_time,
                total_duration,
                audio1_success,
                audio2_success,
                audio3_success
            FROM audio_play_debug
            WHERE audio1_play_time IS NOT NULL 
               OR audio2_play_time IS NOT NULL 
               OR audio3_play_time IS NOT NULL
            ORDER BY call_start_time DESC
            LIMIT 50
        """
        
        cursor.execute(timing_sql)
        results = cursor.fetchall()
        cursor.close()
        
        timing_data = []
        for row in results:
            timing_info = {
                'channel_id': row[0],
                'caller_name': row[1],
                'audio1_play_time': row[2],
                'audio2_play_time': row[3],
                'audio3_play_time': row[4],
                'call_start_time': row[5],
                'call_end_time': row[6],
                'total_duration': row[7],
                'audio1_success': row[8],
                'audio2_success': row[9],
                'audio3_success': row[10]
            }
            timing_data.append(timing_info)
        
        logger.info(f"Retrieved {len(timing_data)} audio timing records")
        return timing_data
        
    except Exception as e:
        logger.error(f"Failed to get audio timing statistics: {e}")
        return []

def get_recent_audio_play_details(connection, limit=20):
    """获取最近的音频播放详细信息"""
    try:
        logger.info(f"Getting recent audio play details (limit: {limit})...")
        cursor = connection.cursor()
        
        details_sql = """
            SELECT 
                channel_id,
                unique_id,
                caller_name,
                audio1_file,
                audio2_file,
                audio3_file,
                audio1_play_time,
                audio2_play_time,
                audio3_play_time,
                audio1_success,
                audio2_success,
                audio3_success,
                audio1_error,
                audio2_error,
                audio3_error,
                call_start_time,
                call_end_time,
                total_duration
            FROM audio_play_debug
            ORDER BY call_start_time DESC
            LIMIT %s
        """
        
        cursor.execute(details_sql, (limit,))
        results = cursor.fetchall()
        cursor.close()
        
        details_data = []
        for row in results:
            detail_info = {
                'channel_id': row[0],
                'unique_id': row[1],
                'caller_name': row[2],
                'audio1_file': row[3],
                'audio2_file': row[4],
                'audio3_file': row[5],
                'audio1_play_time': row[6],
                'audio2_play_time': row[7],
                'audio3_play_time': row[8],
                'audio1_success': row[9],
                'audio2_success': row[10],
                'audio3_success': row[11],
                'audio1_error': row[12],
                'audio2_error': row[13],
                'audio3_error': row[14],
                'call_start_time': row[15],
                'call_end_time': row[16],
                'total_duration': row[17]
            }
            details_data.append(detail_info)
        
        logger.info(f"Retrieved {len(details_data)} recent audio play details")
        return details_data
        
    except Exception as e:
        logger.error(f"Failed to get recent audio play details: {e}")
        return []
