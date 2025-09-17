#!/usr/bin/env python3

"""
数据库操作模块
处理所有数据库相关操作
"""

import logging
from datetime import datetime

logger = logging.getLogger(__name__)

def record_call_info_db(connection, channel, unique_id, callerid_num, callerid_name, 
                       context, extension, priority, request, agi_args):
    """记录呼叫信息到数据库"""
    try:
        logger.info(f"Recording call info to database: {unique_id}")
        cursor = connection.cursor()
        
        # Insert call record into asterisk_call_records table
        insert_sql = """
            INSERT INTO asterisk_call_records (
                agi_channel, agi_uniqueid, agi_callerid_num, agi_callerid_name,
                agi_context, agi_extension, agi_priority, agi_request, agi_args
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """
        data = (
            channel, unique_id, callerid_num, callerid_name,
            context, extension, priority, request, agi_args
        )
        
        logger.debug(f"Executing call record insert: {insert_sql}")
        logger.debug(f"Insert data: {data}")
        cursor.execute(insert_sql, data)
        connection.commit()
        cursor.close()
        
        logger.info(f"Successfully recorded call info: {unique_id}")
        return True
            
    except Exception as e:
        logger.error(f"Database call record insert error: {e}")
        return False

def get_total_audio_count_db(connection):
    """获取数据库中音频文件总数"""
    try:
        logger.info("Querying total audio file count")
        cursor = connection.cursor()
        cursor.execute("SELECT COUNT(*) FROM audio_files")
        count = cursor.fetchone()[0]
        cursor.close()
        logger.info(f"Total audio files in database: {count}")
        return count
    except Exception as e:
        logger.error(f"Database count error: {e}")
        return 0

def get_next_audio_file_db(connection, current_position=0):
    """获取指定位置的音频文件"""
    try:
        logger.info(f"Querying audio file at position {current_position}")
        cursor = connection.cursor()
        
        # Get audio file at specific position (0-based index)
        query = "SELECT audio_name FROM audio_files ORDER BY id LIMIT 1 OFFSET %s"
        logger.debug(f"Executing query: {query} with position {current_position}")
        
        cursor.execute(query, (current_position,))
        
        result = cursor.fetchone()
        cursor.close()
        
        if result:
            audio_file = result[0]
            logger.info(f"Retrieved audio file at position {current_position}: {audio_file}")
            return audio_file
        else:
            logger.warning(f"No audio file found at position {current_position}")
            return None
            
    except Exception as e:
        logger.error(f"Database query error: {e}")
        return None

def create_softphone_registration_table(connection):
    """创建软电话注册状态表"""
    try:
        logger.info("Creating softphone_registration_status table")
        cursor = connection.cursor()
        
        create_table_sql = """
            CREATE TABLE IF NOT EXISTS softphone_registration_status (
                id SERIAL PRIMARY KEY,
                username VARCHAR(50) NOT NULL,
                server_ip VARCHAR(50) NOT NULL,
                server_port INTEGER NOT NULL,
                sip_port INTEGER,
                rtp_port_low INTEGER,
                rtp_port_high INTEGER,
                registration_status VARCHAR(20) NOT NULL,
                registration_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                error_message TEXT,
                process_id INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """
        
        cursor.execute(create_table_sql)
        connection.commit()
        cursor.close()
        
        logger.info("Successfully created softphone_registration_status table")
        return True
        
    except Exception as e:
        logger.error(f"Error creating softphone_registration_status table: {e}")
        return False

def clear_softphone_registration_table(connection):
    """清空软电话注册状态表，并重置自增ID"""
    try:
        logger.info("Clearing softphone_registration_status table and restarting identity")
        cursor = connection.cursor()
        
        # 使用TRUNCATE可以重置自增ID（restart identity），但需要注意权限
        cursor.execute("TRUNCATE TABLE softphone_registration_status RESTART IDENTITY")
        connection.commit()
        cursor.close()
        
        logger.info("Successfully cleared softphone_registration_status table and restarted identity")
        return True
        
    except Exception as e:
        logger.error(f"Error clearing softphone_registration_status table: {e}")
        return False
        return False

def record_softphone_registration_status(connection, username, server_ip, server_port, 
                                       sip_port, rtp_port_low, rtp_port_high, 
                                       registration_status, error_message=None, process_id=None):
    """记录软电话注册状态到数据库"""
    try:
        logger.info(f"Recording softphone registration status for {username}: {registration_status}")
        cursor = connection.cursor()
        
        insert_sql = """
            INSERT INTO softphone_registration_status (
                username, server_ip, server_port, sip_port, rtp_port_low, rtp_port_high,
                registration_status, error_message, process_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """
        
        data = (
            username, server_ip, server_port, sip_port, rtp_port_low, rtp_port_high,
            registration_status, error_message, process_id
        )
        
        logger.debug(f"Executing softphone registration insert: {insert_sql}")
        logger.debug(f"Insert data: {data}")
        cursor.execute(insert_sql, data)
        connection.commit()
        cursor.close()
        
        logger.info(f"Successfully recorded softphone registration status: {username} - {registration_status}")
        return True
        
    except Exception as e:
        logger.error(f"Database softphone registration insert error: {e}")
        return False

def get_softphone_registration_stats(connection):
    """获取软电话注册统计信息"""
    try:
        logger.info("Querying softphone registration statistics")
        cursor = connection.cursor()
        
        stats_sql = """
            SELECT 
                COUNT(*) as total_attempts,
                COUNT(CASE WHEN registration_status = 'SUCCESS' THEN 1 END) as successful_registrations,
                COUNT(CASE WHEN registration_status = 'FAILED' THEN 1 END) as failed_registrations,
                COUNT(CASE WHEN registration_status = 'TIMEOUT' THEN 1 END) as timeout_registrations
            FROM softphone_registration_status;
        """
        
        cursor.execute(stats_sql)
        result = cursor.fetchone()
        cursor.close()
        
        if result:
            stats = {
                'total_attempts': result[0],
                'successful_registrations': result[1],
                'failed_registrations': result[2],
                'timeout_registrations': result[3]
            }
            logger.info(f"Softphone registration stats: {stats}")
            return stats
        else:
            logger.warning("No softphone registration statistics found")
            return None
            
    except Exception as e:
        logger.error(f"Database softphone registration stats error: {e}")
        return None
