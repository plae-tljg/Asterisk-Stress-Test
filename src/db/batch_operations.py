#!/usr/bin/env python3

"""
批量数据库操作模块
实现真正的批量INSERT操作，将多个单独INSERT合并为一个批量INSERT
"""

import logging
import threading
from datetime import datetime
from typing import List, Dict, Any, Tuple

logger = logging.getLogger(__name__)

class BatchInsertManager:
    """批量插入管理器"""
    
    def __init__(self):
        self.call_records_batch = []
        self.audio_play_batch = []
        self.call_end_batch = []
        self.lock = threading.Lock()
    
    def add_call_record(self, data: Dict[str, Any]):
        """添加呼叫记录到批量队列"""
        with self.lock:
            self.call_records_batch.append(data)
    
    def add_audio_play_record(self, data: Dict[str, Any]):
        """添加音频播放记录到批量队列"""
        with self.lock:
            self.audio_play_batch.append(data)
    
    def add_call_end_record(self, data: Dict[str, Any]):
        """添加呼叫结束记录到批量队列"""
        with self.lock:
            self.call_end_batch.append(data)
    
    def get_batch_sizes(self) -> Tuple[int, int, int]:
        """获取当前批量大小"""
        with self.lock:
            return len(self.call_records_batch), len(self.audio_play_batch), len(self.call_end_batch)
    
    def clear_batches(self):
        """清空所有批量队列"""
        with self.lock:
            self.call_records_batch.clear()
            self.audio_play_batch.clear()
            self.call_end_batch.clear()

def batch_insert_call_records(connection, records: List[Dict[str, Any]]) -> bool:
    """批量插入呼叫记录"""
    if not records:
        return True
    
    try:
        logger.info(f"开始批量插入 {len(records)} 条呼叫记录")
        cursor = connection.cursor()
        
        # 构建批量INSERT语句
        insert_sql = """
            INSERT INTO asterisk_call_records (
                agi_channel, agi_uniqueid, agi_callerid_num, agi_callerid_name,
                agi_context, agi_extension, agi_priority, agi_request, agi_args
            ) VALUES %s
        """
        
        # 准备批量数据
        values_list = []
        for record in records:
            values_list.append((
                record['channel'],
                record['unique_id'],
                record['callerid_num'],
                record['callerid_name'],
                record['context'],
                record['extension'],
                record['priority'],
                record['request'],
                record['agi_args']
            ))
        
        # 使用execute_values进行批量插入
        from psycopg2.extras import execute_values
        execute_values(
            cursor, insert_sql, values_list,
            template=None, page_size=1000
        )
        
        connection.commit()
        cursor.close()
        
        logger.info(f"成功批量插入 {len(records)} 条呼叫记录")
        return True
        
    except Exception as e:
        logger.error(f"批量插入呼叫记录失败: {e}")
        return False

def batch_insert_audio_play_records(connection, records: List[Dict[str, Any]]) -> bool:
    """批量插入音频播放记录"""
    if not records:
        return True
    
    try:
        logger.info(f"开始批量插入 {len(records)} 条音频播放记录")
        cursor = connection.cursor()
        
        # 按channel_id和unique_id分组，因为需要更新现有记录
        grouped_records = {}
        for record in records:
            key = (record['channel'], record['unique_id'])
            if key not in grouped_records:
                grouped_records[key] = {
                    'channel': record['channel'],
                    'unique_id': record['unique_id'],
                    'caller_num': record['callerid_num'],
                    'caller_name': record['callerid_name'],
                    'rounds': {}
                }
            
            round_num = record['round']
            grouped_records[key]['rounds'][round_num] = {
                'audio_file': record['audio_file'],
                'success': record['success'],
                'error': record['error'],
                'play_time': record['play_time']
            }
        
        # 处理每个分组
        for (channel, unique_id), group_data in grouped_records.items():
            # 检查是否已存在记录
            check_sql = "SELECT id FROM audio_play_debug WHERE channel_id = %s AND unique_id = %s"
            cursor.execute(check_sql, (channel, unique_id))
            existing_record = cursor.fetchone()
            
            if existing_record:
                # 更新现有记录
                record_id = existing_record[0]
                for round_num, round_data in group_data['rounds'].items():
                    audio_prefix = f"audio{round_num}"
                    update_sql = f"""
                        UPDATE audio_play_debug SET 
                            {audio_prefix}_played = %s,
                            {audio_prefix}_file = %s,
                            {audio_prefix}_success = %s,
                            {audio_prefix}_error = %s,
                            {audio_prefix}_play_time = %s
                        WHERE id = %s
                    """
                    cursor.execute(update_sql, (
                        round_data['success'],
                        round_data['audio_file'],
                        round_data['success'],
                        round_data['error'],
                        round_data['play_time'],
                        record_id
                    ))
            else:
                # 创建新记录 - 需要处理多个轮次
                if len(group_data['rounds']) == 1:
                    # 只有一个轮次，直接插入
                    round_num = list(group_data['rounds'].keys())[0]
                    round_data = group_data['rounds'][round_num]
                    audio_prefix = f"audio{round_num}"
                    
                    insert_sql = f"""
                        INSERT INTO audio_play_debug (
                            channel_id, unique_id, caller_num, caller_name,
                            {audio_prefix}_played, {audio_prefix}_file, {audio_prefix}_success, 
                            {audio_prefix}_error, {audio_prefix}_play_time
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """
                    cursor.execute(insert_sql, (
                        channel, unique_id, group_data['caller_num'], group_data['caller_name'],
                        round_data['success'], round_data['audio_file'], round_data['success'],
                        round_data['error'], round_data['play_time']
                    ))
                else:
                    # 多个轮次，需要构建复杂的INSERT语句
                    fields = ['channel_id', 'unique_id', 'caller_num', 'caller_name']
                    values = [channel, unique_id, group_data['caller_num'], group_data['caller_name']]
                    placeholders = ['%s', '%s', '%s', '%s']
                    
                    for round_num in sorted(group_data['rounds'].keys()):
                        round_data = group_data['rounds'][round_num]
                        audio_prefix = f"audio{round_num}"
                        fields.extend([
                            f"{audio_prefix}_played",
                            f"{audio_prefix}_file", 
                            f"{audio_prefix}_success",
                            f"{audio_prefix}_error",
                            f"{audio_prefix}_play_time"
                        ])
                        values.extend([
                            round_data['success'],
                            round_data['audio_file'],
                            round_data['success'],
                            round_data['error'],
                            round_data['play_time']
                        ])
                        placeholders.extend(['%s', '%s', '%s', '%s', '%s'])
                    
                    insert_sql = f"""
                        INSERT INTO audio_play_debug ({', '.join(fields)})
                        VALUES ({', '.join(placeholders)})
                    """
                    cursor.execute(insert_sql, values)
        
        connection.commit()
        cursor.close()
        
        logger.info(f"成功批量插入 {len(records)} 条音频播放记录")
        return True
        
    except Exception as e:
        logger.error(f"批量插入音频播放记录失败: {e}")
        return False

def batch_update_call_end_records(connection, records: List[Dict[str, Any]]) -> bool:
    """批量更新呼叫结束记录"""
    if not records:
        return True
    
    try:
        logger.info(f"开始批量更新 {len(records)} 条呼叫结束记录")
        cursor = connection.cursor()
        
        # 构建批量UPDATE语句
        update_sql = """
            UPDATE audio_play_debug SET 
                call_end_time = %s,
                total_duration = %s
            WHERE channel_id = %s AND unique_id = %s
        """
        
        # 准备批量数据
        values_list = []
        for record in records:
            values_list.append((
                record['call_end_time'],
                record['duration'],
                record['channel'],
                record['unique_id']
            ))
        
        # 使用execute_values进行批量更新
        from psycopg2.extras import execute_values
        execute_values(
            cursor, update_sql, values_list,
            template=None, page_size=1000
        )
        
        connection.commit()
        cursor.close()
        
        logger.info(f"成功批量更新 {len(records)} 条呼叫结束记录")
        return True
        
    except Exception as e:
        logger.error(f"批量更新呼叫结束记录失败: {e}")
        return False

def process_all_batches(connection, batch_manager: BatchInsertManager) -> bool:
    """处理所有批量数据"""
    try:
        call_count, audio_count, end_count = batch_manager.get_batch_sizes()
        
        if call_count == 0 and audio_count == 0 and end_count == 0:
            return True
        
        logger.info(f"开始处理批量数据: 呼叫记录={call_count}, 音频播放={audio_count}, 呼叫结束={end_count}")
        
        success = True
        
        # 处理呼叫记录批量
        if call_count > 0:
            with batch_manager.lock:
                call_records = list(batch_manager.call_records_batch)
                batch_manager.call_records_batch.clear()
            
            if not batch_insert_call_records(connection, call_records):
                success = False
        
        # 处理音频播放记录批量
        if audio_count > 0:
            with batch_manager.lock:
                audio_records = list(batch_manager.audio_play_batch)
                batch_manager.audio_play_batch.clear()
            
            if not batch_insert_audio_play_records(connection, audio_records):
                success = False
        
        # 处理呼叫结束记录批量
        if end_count > 0:
            with batch_manager.lock:
                end_records = list(batch_manager.call_end_batch)
                batch_manager.call_end_batch.clear()
            
            if not batch_update_call_end_records(connection, end_records):
                success = False
        
        if success:
            logger.info("所有批量数据处理完成")
        else:
            logger.error("部分批量数据处理失败")
        
        return success
        
    except Exception as e:
        logger.error(f"处理批量数据时发生错误: {e}")
        return False
