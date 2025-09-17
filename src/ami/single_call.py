"""
AMI 呼叫管理器
提供单个呼叫和并发呼叫的功能
"""
import time
from asterisk.ami import AMIClient, SimpleAction
from src.utils.config import (
    ASTERISK_SERVER_IP, ASTERISK_SERVER_PORT, AMI_USERNAME, AMI_PASSWORD, 
    CONTEXT, CALL_DURATION_TIMEOUT, DEFAULT_CALL_FROM_PREFIX,
    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY
)
from src.utils.utils import extract_message_from_response_str


class AMICallManager:
    """AMI 呼叫管理器类"""
    
    def __init__(self, host=ASTERISK_SERVER_IP, port=ASTERISK_SERVER_PORT, username=AMI_USERNAME, password=AMI_PASSWORD):
        """
        初始化 AMI 呼叫管理器
        
        Args:
            host: AMI 服务器地址
            port: AMI 服务器端口
            username: AMI 用户名
            password: AMI 密码
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
    
    def make_single_call(self, caller_ext, callee_ext, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
        """
        发起单个呼叫，支持重试机制
        
        Args:
            caller_ext: 主叫分机号
            callee_ext: 被叫分机号
            max_retries: 最大重试次数
            retry_delay: 重试间隔（秒）
            
        Returns:
            bool: 呼叫是否成功
        """
        client = None
        retry_count = 0
        
        while retry_count <= max_retries:
            try:
                client = AMIClient(address=self.host, port=self.port)
                login_future = client.login(username=self.username, secret=self.password)
                login_response = login_future.response

                if login_response.status != 'Success':
                    print(f"[{caller_ext}] 登录失败. 状态: {login_response.status}")
                    if retry_count < max_retries:
                        retry_count += 1
                        print(f"[{caller_ext}] 登录失败，{retry_delay}秒后进行第{retry_count}次重试...")
                        time.sleep(retry_delay)
                        continue
                    else:
                        print(f"[{caller_ext}] 登录失败，已达到最大重试次数({max_retries})")
                        return False

                print(f"[{caller_ext}] 成功登录到Asterisk AMI.")

                call_from_channel = f"{DEFAULT_CALL_FROM_PREFIX}{caller_ext}"
                action_id = f"Originate-{caller_ext}-to-{callee_ext}"

                action = SimpleAction(
                    'Originate',
                    Channel=call_from_channel,
                    Exten=callee_ext,
                    Priority=1,
                    Context=CONTEXT,
                    CallerID=f"{caller_ext}",  # 直接使用分机号作为CallerID
                    Timeout=CALL_DURATION_TIMEOUT,
                    ActionID=action_id
                )

                if retry_count == 0:
                    print(f"[{action_id}] 正在尝试发起呼叫: {call_from_channel} -> {callee_ext}...")
                else:
                    print(f"[{action_id}] 第{retry_count}次重试发起呼叫: {call_from_channel} -> {callee_ext}...")

                originate_future = client.send_action(action)
                originate_response = originate_future.response

                if originate_response.status == 'Success':
                    if retry_count > 0:
                        print(f"[{action_id}] 第{retry_count}次重试呼叫发起成功. 消息: {extract_message_from_response_str(originate_response)}")
                    else:
                        print(f"[{action_id}] 呼叫发起成功. 消息: {extract_message_from_response_str(originate_response)}")
                    return True
                else:
                    print(f"[{action_id}] 呼叫发起失败. 状态: {originate_response.status}. 错误信息: {extract_message_from_response_str(originate_response)}")
                    if retry_count < max_retries:
                        retry_count += 1
                        print(f"[{action_id}] 呼叫失败，{retry_delay}秒后进行第{retry_count}次重试...")
                        time.sleep(retry_delay)
                        continue
                    else:
                        print(f"[{action_id}] 呼叫失败，已达到最大重试次数({max_retries})")
                        return False

            except Exception as e:
                print(f"[{caller_ext}] 呼叫发起过程中发生异常: {e}")
                if retry_count < max_retries:
                    retry_count += 1
                    print(f"[{caller_ext}] 发生异常，{retry_delay}秒后进行第{retry_count}次重试...")
                    time.sleep(retry_delay)
                    continue
                else:
                    print(f"[{caller_ext}] 发生异常，已达到最大重试次数({max_retries})")
                    return False
            finally:
                if client:
                    try:
                        client.logoff()
                        if retry_count == 0 or retry_count > max_retries:
                            print(f"[{caller_ext}] 已断开AMI连接。")
                    except:
                        pass
        
        return False
    
    def make_single_call_async(self, caller_ext, callee_ext, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
        """
        异步版本的单个呼叫函数
        
        Args:
            caller_ext: 主叫分机号
            callee_ext: 被叫分机号
            max_retries: 最大重试次数
            retry_delay: 重试间隔（秒）
            
        Returns:
            bool: 呼叫是否成功
        """
        import asyncio
        return asyncio.get_event_loop().run_in_executor(
            None, self.make_single_call, caller_ext, callee_ext, max_retries, retry_delay
        )


# 便捷函数，用于向后兼容
def make_single_call_sync(caller_ext, callee_ext, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY, 
                         server_ip=ASTERISK_SERVER_IP, server_port=ASTERISK_SERVER_PORT):
    """
    同步版本的单个呼叫函数，用于在线程池中执行，支持重试机制
    这是为了向后兼容而保留的函数
    
    Args:
        caller_ext: 主叫分机号
        callee_ext: 被叫分机号
        max_retries: 最大重试次数
        retry_delay: 重试间隔（秒）
        server_ip: Asterisk服务器IP
        server_port: Asterisk服务器端口
        
    Returns:
        bool: 呼叫是否成功
    """
    manager = AMICallManager(host=server_ip, port=server_port)
    return manager.make_single_call(caller_ext, callee_ext, max_retries, retry_delay)
