#!/usr/bin/env python3

"""
AMI Channel Monitor
Monitors active channels via AMI and manages resource cleanup asynchronously
"""

import logging
import threading
import time
from datetime import datetime
from typing import Dict, Set, Optional
import asterisk.manager

logger = logging.getLogger(__name__)

class AMIChannelMonitor:
    """AMI通道监控器 - 监控活动通道并管理资源清理"""
    
    def __init__(self, ami_host: str, ami_port: int, ami_user: str, ami_secret: str):
        self.ami_host = ami_host
        self.ami_port = ami_port
        self.ami_user = ami_user
        self.ami_secret = ami_secret
        
        self.manager = None
        self.monitor_thread = None
        self.running = False
        self.lock = threading.Lock()
        
        # 通道跟踪
        self.active_channels: Set[str] = set()
        self.channel_to_logger: Dict[str, str] = {}  # channel -> logger_name mapping
        self.last_cleanup_time = datetime.now()
        self.cleanup_interval = 30  # 30秒清理一次
        
        # 统计信息
        self.total_channels_monitored = 0
        self.total_cleanups_performed = 0
        
    def start_monitoring(self):
        """启动AMI监控"""
        try:
            logger.info(f"正在连接AMI服务器: {self.ami_host}:{self.ami_port}")
            logger.info(f"使用用户名: {self.ami_user}")
            
            # 创建AMI管理器
            logger.debug("创建AMI管理器对象...")
            self.manager = asterisk.manager.Manager()
            
            # 连接到AMI服务器
            logger.debug(f"连接到 {self.ami_host}:{self.ami_port}...")
            self.manager.connect(self.ami_host, self.ami_port)
            logger.info("✅ AMI TCP连接成功")
            
            # 登录到AMI
            logger.debug(f"使用用户名 {self.ami_user} 登录...")
            self.manager.login(self.ami_user, self.ami_secret)
            logger.info("✅ AMI登录成功")
            
            # 测试连接
            logger.debug("测试AMI连接...")
            test_response = self.manager.command('core show version')
            if test_response and hasattr(test_response, 'data'):
                logger.info("✅ AMI连接测试成功")
            else:
                logger.warning("⚠️ AMI连接测试响应异常")
            
            logger.info("🚀 AMI连接成功，开始监控通道")
            
            # 启动监控线程
            self.running = True
            self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
            self.monitor_thread.start()
            
            return True
            
        except Exception as e:
            logger.error(f"❌ AMI连接失败: {e}")
            logger.error(f"连接参数: host={self.ami_host}, port={self.ami_port}, user={self.ami_user}")
            logger.error("请检查以下配置:")
            logger.error("1. Asterisk服务器是否运行")
            logger.error("2. manager.conf中是否启用了AMI服务 (enabled = yes)")
            logger.error("3. 用户名和密码是否正确")
            logger.error("4. 网络连接是否正常")
            logger.error("5. 防火墙是否阻止了5038端口")
            return False
    
    def stop_monitoring(self):
        """停止AMI监控"""
        self.running = False
        
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        
        if self.manager:
            try:
                self.manager.logoff()
                self.manager.close()
            except:
                pass
        
        logger.info("AMI监控已停止")
    
    def register_channel_logger(self, channel: str, logger_name: str):
        """注册通道和日志记录器的映射"""
        with self.lock:
            self.channel_to_logger[channel] = logger_name
            logger.debug(f"注册通道日志映射: {channel} -> {logger_name}")
    
    def _monitor_loop(self):
        """监控循环"""
        consecutive_failures = 0
        max_consecutive_failures = 5
        
        while self.running:
            try:
                # 检查AMI连接状态
                if not self._is_ami_connected():
                    logger.warning("⚠️ AMI连接已断开，尝试重新连接...")
                    if self._reconnect_ami():
                        consecutive_failures = 0
                        logger.info("🎉 AMI重新连接成功，继续监控")
                    else:
                        consecutive_failures += 1
                        logger.error(f"❌ AMI重新连接失败 (第 {consecutive_failures} 次)")
                        if consecutive_failures >= max_consecutive_failures:
                            logger.error(f"💥 AMI连接失败次数过多 ({consecutive_failures})，停止监控")
                            break
                        logger.info(f"⏳ 等待30秒后重试... (剩余重试次数: {max_consecutive_failures - consecutive_failures})")
                        time.sleep(30)  # 连接失败时等待更长时间
                        continue
                
                # 获取当前活动通道
                current_channels = self._get_active_channels()
                
                with self.lock:
                    # 找出已结束的通道
                    ended_channels = self.active_channels - current_channels
                    
                    if ended_channels:
                        logger.info(f"检测到 {len(ended_channels)} 个通道已结束")
                        self._cleanup_ended_channels(ended_channels)
                    
                    # 更新活动通道列表
                    self.active_channels = current_channels
                    self.total_channels_monitored = len(current_channels)
                
                # 定期清理
                if (datetime.now() - self.last_cleanup_time).total_seconds() > self.cleanup_interval:
                    self._periodic_cleanup()
                    self.last_cleanup_time = datetime.now()
                
                # 重置失败计数
                consecutive_failures = 0
                
                # 等待下次检查
                time.sleep(5)  # 每5秒检查一次
                
            except Exception as e:
                consecutive_failures += 1
                logger.error(f"监控循环错误: {e}")
                
                if consecutive_failures >= max_consecutive_failures:
                    logger.error(f"监控循环失败次数过多 ({consecutive_failures})，停止监控")
                    break
                
                time.sleep(10)  # 出错时等待更长时间
    
    def _is_ami_connected(self) -> bool:
        """检查AMI连接状态"""
        try:
            if not self.manager:
                return False
            
            # 尝试发送一个简单的命令来检查连接
            response = self.manager.command('core show version')
            # 检查响应是否有效
            if response and hasattr(response, 'data'):
                return True
            return False
            
        except Exception as e:
            logger.debug(f"AMI连接检查失败: {e}")
            return False
    
    def _reconnect_ami(self) -> bool:
        """重新连接AMI"""
        try:
            logger.info("🔄 开始重新连接AMI...")
            
            # 关闭现有连接
            if self.manager:
                try:
                    logger.debug("关闭现有AMI连接...")
                    self.manager.logoff()
                    self.manager.close()
                    logger.debug("现有连接已关闭")
                except Exception as e:
                    logger.debug(f"关闭现有连接时出错: {e}")
            
            # 创建新连接
            logger.debug("创建新的AMI管理器...")
            self.manager = asterisk.manager.Manager()
            
            logger.debug(f"重新连接到 {self.ami_host}:{self.ami_port}...")
            self.manager.connect(self.ami_host, self.ami_port)
            logger.info("✅ AMI重新连接TCP成功")
            
            logger.debug(f"使用用户名 {self.ami_user} 重新登录...")
            self.manager.login(self.ami_user, self.ami_secret)
            logger.info("✅ AMI重新登录成功")
            
            # 测试重新连接
            logger.debug("测试重新连接...")
            test_response = self.manager.command('core show version')
            if test_response and hasattr(test_response, 'data'):
                logger.info("✅ AMI重新连接测试成功")
            else:
                logger.warning("⚠️ AMI重新连接测试响应异常")
            
            logger.info("🚀 AMI重新连接成功")
            return True
            
        except Exception as e:
            logger.error(f"❌ AMI重新连接失败: {e}")
            logger.error(f"重连参数: host={self.ami_host}, port={self.ami_port}, user={self.ami_user}")
            return False
    
    def _get_active_channels(self) -> Set[str]:
        """获取当前活动通道列表"""
        try:
            # 获取通道状态
            response = self.manager.command('core show channels concise')
            
            # 检查响应是否有效
            if not response or not hasattr(response, 'data'):
                logger.warning("AMI命令响应无效")
                return set()
            
            channels = set()
            for line in response.data.split('\n'):
                if line.strip():
                    parts = line.split('!')
                    if len(parts) > 0:
                        channel = parts[0].strip()
                        if channel and not channel.startswith('==='):
                            channels.add(channel)
            
            return channels
            
        except Exception as e:
            error_msg = str(e)
            # 检查是否是连接终止错误
            if "Connection Terminated" in error_msg or "Not connected" in error_msg:
                logger.warning(f"AMI连接已终止: {error_msg}")
                # 标记连接为断开状态
                self.manager = None
            else:
                logger.error(f"获取活动通道失败: {error_msg}")
            return set()
    
    def _cleanup_ended_channels(self, ended_channels: Set[str]):
        """清理已结束的通道资源"""
        cleanup_count = 0
        
        for channel in ended_channels:
            try:
                # 清理日志记录器
                if channel in self.channel_to_logger:
                    logger_name = self.channel_to_logger[channel]
                    self._cleanup_logger(logger_name)
                    del self.channel_to_logger[channel]
                    cleanup_count += 1
                
                # 清理呼叫跟踪器
                self._cleanup_call_tracker(channel)
                
            except Exception as e:
                logger.error(f"清理通道 {channel} 资源失败: {e}")
        
        if cleanup_count > 0:
            logger.info(f"成功清理 {cleanup_count} 个通道的资源")
            self.total_cleanups_performed += cleanup_count
    
    def _cleanup_logger(self, logger_name: str):
        """清理日志记录器"""
        try:
            from src.utils.logging_manager import get_logging_manager
            
            logging_manager = get_logging_manager()
            if logging_manager:
                # 通过日志记录器名称找到对应的通道
                for channel, individual_logger in logging_manager.individual_loggers.items():
                    if individual_logger.logger.name == logger_name:
                        logging_manager.remove_individual_logger(channel)
                        logger.debug(f"清理日志记录器: {logger_name}")
                        break
                        
        except Exception as e:
            logger.error(f"清理日志记录器 {logger_name} 失败: {e}")
    
    def _cleanup_call_tracker(self, channel: str):
        """清理呼叫跟踪器"""
        try:
            from src.utils.call_tracker import CallTracker
            
            # 这里可以添加呼叫跟踪器的清理逻辑
            # 例如清理过期的呼叫记录
            logger.debug(f"清理呼叫跟踪器: {channel}")
            
        except Exception as e:
            logger.error(f"清理呼叫跟踪器 {channel} 失败: {e}")
    
    def _periodic_cleanup(self):
        """定期清理"""
        try:
            logger.info("执行定期资源清理...")
            
            # 清理过期的日志记录器
            from src.utils.logging_manager import get_logging_manager
            logging_manager = get_logging_manager()
            if logging_manager:
                cleaned_count = logging_manager.cleanup_stale_loggers(max_age_hours=1)
                if cleaned_count > 0:
                    logger.info(f"定期清理了 {cleaned_count} 个过期日志记录器")
            
            # 强制垃圾回收
            import gc
            collected = gc.collect()
            if collected > 0:
                logger.info(f"垃圾回收: {collected} 个对象")
            
        except Exception as e:
            logger.error(f"定期清理失败: {e}")
    
    def get_stats(self) -> dict:
        """获取监控统计信息"""
        with self.lock:
            return {
                'active_channels': len(self.active_channels),
                'total_channels_monitored': self.total_channels_monitored,
                'total_cleanups_performed': self.total_cleanups_performed,
                'channel_logger_mappings': len(self.channel_to_logger),
                'monitoring_active': self.running,
                'last_cleanup_time': self.last_cleanup_time.isoformat()
            }

# 全局监控器实例
_channel_monitor: Optional[AMIChannelMonitor] = None

def initialize_channel_monitor(ami_host: str, ami_port: int, ami_user: str, ami_secret: str) -> bool:
    """初始化通道监控器"""
    global _channel_monitor
    
    try:
        logger.info(f"🔧 开始初始化AMI通道监控器...")
        logger.info(f"📡 连接参数: {ami_host}:{ami_port}, 用户: {ami_user}")
        
        _channel_monitor = AMIChannelMonitor(ami_host, ami_port, ami_user, ami_secret)
        logger.info("📋 AMIChannelMonitor对象创建成功")
        
        success = _channel_monitor.start_monitoring()
        logger.info(f"🚀 AMI监控启动结果: {success}")
        
        if success:
            logger.info("✅ 通道监控器初始化成功")
        else:
            logger.error("❌ 通道监控器初始化失败")
            _channel_monitor = None
        
        return success
        
    except Exception as e:
        logger.error(f"💥 初始化通道监控器异常: {e}")
        logger.error(f"异常类型: {type(e).__name__}")
        import traceback
        logger.error(f"异常堆栈: {traceback.format_exc()}")
        _channel_monitor = None
        return False

def cleanup_channel_monitor():
    """清理通道监控器"""
    global _channel_monitor
    
    if _channel_monitor:
        _channel_monitor.stop_monitoring()
        _channel_monitor = None
        logger.info("通道监控器已清理")

def get_channel_monitor() -> Optional[AMIChannelMonitor]:
    """获取通道监控器实例"""
    return _channel_monitor

def register_channel_logger(channel: str, logger_name: str):
    """注册通道日志映射"""
    if _channel_monitor:
        _channel_monitor.register_channel_logger(channel, logger_name)

def get_monitor_stats() -> dict:
    """获取监控统计信息"""
    if _channel_monitor:
        return _channel_monitor.get_stats()
    return {'error': '监控器未初始化'}

if __name__ == "__main__":
    """测试AMI通道监控器"""
    import time
    
    # 使用与其他脚本相同的配置
    ASTERISK_SERVER_IP = "192.168.10.181"
    ASTERISK_AMI_SERVER_PORT = 5038
    AMI_USERNAME = "amiuser"
    AMI_PASSWORD = "password"
    
    print("=== AMI通道监控器测试 ===")
    print(f"连接信息: {ASTERISK_SERVER_IP}:{ASTERISK_AMI_SERVER_PORT}")
    print(f"用户名: {AMI_USERNAME}")
    print()
    
    try:
        # 初始化监控器
        print("正在初始化AMI通道监控器...")
        success = initialize_channel_monitor(
            ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT, AMI_USERNAME, AMI_PASSWORD
        )
        
        if success:
            print("✅ AMI通道监控器初始化成功!")
            print("开始监控活动通道...")
            print("按 Ctrl+C 停止监控")
            print()
            
            # 监控循环
            try:
                while True:
                    stats = get_monitor_stats()
                    print(f"📊 监控状态: {stats}")
                    time.sleep(10)  # 每10秒报告一次状态
                    
            except KeyboardInterrupt:
                print("\n🛑 用户中断监控")
                
        else:
            print("❌ AMI通道监控器初始化失败!")
            print("请检查以下配置:")
            print(f"1. Asterisk服务器地址: {ASTERISK_SERVER_IP}")
            print(f"2. AMI端口: {ASTERISK_AMI_SERVER_PORT}")
            print(f"3. 用户名: {AMI_USERNAME}")
            print(f"4. 密码: {AMI_PASSWORD}")
            print()
            print("确保Asterisk的manager.conf已正确配置:")
            print("- enabled = yes")
            print("- 用户名和密码正确")
            print("- 网络连接正常")
            
    except Exception as e:
        print(f"💥 测试过程中发生错误: {e}")
        
    finally:
        print("正在清理监控器...")
        cleanup_channel_monitor()
        print("👋 测试完成!")
