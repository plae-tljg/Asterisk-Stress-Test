#!/usr/bin/env python3

"""
呼叫跟踪模块
跟踪每个通道的呼叫状态和事件
"""

import threading
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

class CallTracker:
    """呼叫跟踪类 - 跟踪每个通道的呼叫状态"""
    def __init__(self):
        self.lock = threading.Lock()
        self.active_calls = {}  # {channel_id: call_info}
        self.call_history = []  # 历史记录
    
    def start_call(self, channel_id, caller_info, addr):
        """开始跟踪一个呼叫"""
        with self.lock:
            call_info = {
                'channel_id': channel_id,
                'caller_num': caller_info.get('callerid_num', 'unknown'),
                'caller_name': caller_info.get('callerid_name', 'unknown'),
                'context': caller_info.get('context', 'unknown'),
                'extension': caller_info.get('extension', 'unknown'),
                'addr': addr,
                'start_time': datetime.now(),
                'status': 'active',
                'events': [],
                'audio_files_played': [],
                'errors': []
            }
            self.active_calls[channel_id] = call_info
            self._log_call_event(channel_id, "呼叫开始", f"呼叫者: {call_info['caller_num']} ({call_info['caller_name']})")
            return call_info
    
    def log_event(self, channel_id, event_type, message, details=None):
        """记录呼叫事件"""
        with self.lock:
            if channel_id in self.active_calls:
                event = {
                    'timestamp': datetime.now(),
                    'type': event_type,
                    'message': message,
                    'details': details
                }
                self.active_calls[channel_id]['events'].append(event)
                self._log_call_event(channel_id, event_type, message)
    
    def log_audio_play(self, channel_id, audio_file, success=True, error=None):
        """记录音频播放"""
        with self.lock:
            if channel_id in self.active_calls:
                audio_info = {
                    'timestamp': datetime.now(),
                    'file': audio_file,
                    'success': success,
                    'error': error
                }
                self.active_calls[channel_id]['audio_files_played'].append(audio_info)
                status = "成功" if success else "失败"
                self._log_call_event(channel_id, "音频播放", f"{audio_file} - {status}")
                if error:
                    self.active_calls[channel_id]['errors'].append(error)
    
    def log_error(self, channel_id, error_type, error_message):
        """记录错误"""
        with self.lock:
            if channel_id in self.active_calls:
                error_info = {
                    'timestamp': datetime.now(),
                    'type': error_type,
                    'message': error_message
                }
                self.active_calls[channel_id]['errors'].append(error_info)
                self._log_call_event(channel_id, "错误", f"{error_type}: {error_message}")
    
    def end_call(self, channel_id, status='completed'):
        """结束呼叫跟踪"""
        with self.lock:
            if channel_id in self.active_calls:
                call_info = self.active_calls[channel_id]
                call_info['end_time'] = datetime.now()
                call_info['status'] = status
                call_info['duration'] = (call_info['end_time'] - call_info['start_time']).total_seconds()
                
                # 移动到历史记录
                self.call_history.append(call_info)
                del self.active_calls[channel_id]
                
                self._log_call_event(channel_id, "呼叫结束", f"状态: {status}, 持续时间: {call_info['duration']:.1f}秒")
                
                # 保持最近1000条历史记录
                if len(self.call_history) > 1000:
                    self.call_history = self.call_history[-1000:]
    
    def _log_call_event(self, channel_id, event_type, message):
        """内部方法：记录呼叫事件到日志"""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        logger.info(f"[{timestamp}] [通道:{channel_id}] [{event_type}] {message}")
    
    def get_call_summary(self, channel_id):
        """获取呼叫摘要"""
        with self.lock:
            if channel_id in self.active_calls:
                return self.active_calls[channel_id]
            # 从历史记录中查找
            for call in reversed(self.call_history):
                if call['channel_id'] == channel_id:
                    return call
            return None
    
    def get_all_active_calls(self):
        """获取所有活跃呼叫"""
        with self.lock:
            return self.active_calls.copy()
    
    def get_call_statistics(self):
        """获取呼叫统计"""
        with self.lock:
            total_calls = len(self.call_history) + len(self.active_calls)
            completed_calls = len([c for c in self.call_history if c['status'] == 'completed'])
            failed_calls = len([c for c in self.call_history if c['status'] == 'failed'])
            active_calls = len(self.active_calls)
            
            return {
                'total_calls': total_calls,
                'completed_calls': completed_calls,
                'failed_calls': failed_calls,
                'active_calls': active_calls,
                'success_rate': (completed_calls / total_calls * 100) if total_calls > 0 else 0
            }

class ConnectionStats:
    """连接统计类"""
    def __init__(self):
        self.lock = threading.Lock()
        self.total_connections = 0
        self.active_connections = 0
        self.completed_connections = 0
        self.failed_connections = 0
        self.start_time = datetime.now()
    
    def connection_started(self):
        with self.lock:
            self.total_connections += 1
            self.active_connections += 1
    
    def connection_completed(self):
        with self.lock:
            self.active_connections -= 1
            self.completed_connections += 1
    
    def connection_failed(self):
        with self.lock:
            self.active_connections -= 1
            self.failed_connections += 1
    
    def get_stats(self):
        with self.lock:
            uptime = (datetime.now() - self.start_time).total_seconds()
            return {
                'total': self.total_connections,
                'active': self.active_connections,
                'completed': self.completed_connections,
                'failed': self.failed_connections,
                'uptime': uptime
            }
