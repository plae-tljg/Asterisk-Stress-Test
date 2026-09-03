#!/usr/bin/env python3

"""
精确的AMI并发呼叫服务器
修复重试机制和通道创建问题，确保准确的并发数
"""

import threading
import time
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from asterisk.ami import AMIClient, SimpleAction
import queue
import logging

# === CONFIG ===
try:
    from src.utils.config import (
        DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY,
        DEFAULT_MAX_WORKERS, ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT,
        AMI_USERNAME, AMI_PASSWORD
    )
except ImportError:
    DEFAULT_MAX_RETRIES = 1  # 减少重试次数
    DEFAULT_RETRY_DELAY = 0.5  # 减少重试延迟
    DEFAULT_MAX_WORKERS = 200  # 增加工作线程
    ASTERISK_SERVER_IP = '127.0.0.1'
    ASTERISK_AMI_SERVER_PORT = 5038
    AMI_USERNAME = 'admin'
    AMI_PASSWORD = 'secret'

logging.basicConfig(level=logging.WARNING)

# === CONNECTION POOL ===
class AMIConnectionPool:
    def __init__(self, host, port, username, password, pool_size=100):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.pool_size = pool_size
        self.connections = queue.Queue(maxsize=pool_size)
        self._init_connections()

    def _init_connections(self):
        for _ in range(self.pool_size):
            try:
                client = AMIClient(address=self.host, port=self.port)
                future = client.login(username=self.username, secret=self.password)
                if future.response and future.response.status == 'Success':
                    self.connections.put(client)
            except: 
                pass  # Silent fail — will create on demand

    def get_connection(self):
        try:
            return self.connections.get_nowait()
        except queue.Empty:
            client = AMIClient(address=self.host, port=self.port)
            future = client.login(username=self.username, secret=self.password)
            if future.response and future.response.status == 'Success':
                return client
            else:
                raise Exception("无法登录AMI")

    def return_connection(self, client):
        try:
            self.connections.put_nowait(client)
        except queue.Full:
            client.logoff()

    def close_all(self):
        while not self.connections.empty():
            try:
                client = self.connections.get_nowait()
                client.logoff()
            except: 
                pass

ami_pool = None

# === MAKE CALL (精确版本) ===
def make_call_accurate(call_id, max_retries=1, retry_delay=0.5):
    """
    精确的呼叫函数 - 确保每个call_id只发起一次呼叫
    """
    global ami_pool
    client = None
    retry_count = 0
    start_time = time.time()

    while retry_count <= max_retries:
        try:
            client = ami_pool.get_connection()

            # 使用唯一的通道名称，避免重复
            unique_channel = f"Local/{call_id:04d}@stress-call-flow/n"
            
            # ✅ 精确的通道配置
            action = SimpleAction(
                'Originate',
                Channel=unique_channel,
                Exten='1201',
                Context='stress-call-flow',
                Priority=1,
                CallerID=f'StressTest-{call_id:04d} <{call_id:04d}>',
                Timeout=30000,
                Async=True
            )

            response = client.send_action(action).response

            if not response:
                raise Exception("无响应")

            # ✅ 只有Success才认为呼叫成功
            if response.status == 'Success':
                ami_pool.return_connection(client)
                return {
                    'call_id': call_id,
                    'success': True,
                    'error': None,
                    'retry_count': retry_count,
                    'duration': time.time() - start_time,
                    'channel': unique_channel
                }
            else:
                error_msg = getattr(response, 'message', '未知错误')
                if retry_count < max_retries:
                    retry_count += 1
                    time.sleep(retry_delay)
                    continue
                else:
                    ami_pool.return_connection(client)
                    return {
                        'call_id': call_id,
                        'success': False,
                        'error': f"AMI拒绝: {error_msg}",
                        'retry_count': retry_count,
                        'duration': time.time() - start_time,
                        'channel': unique_channel
                    }

        except Exception as e:
            if retry_count < max_retries:
                retry_count += 1
                time.sleep(retry_delay)
                continue
            else:
                if client:
                    ami_pool.return_connection(client)
                return {
                    'call_id': call_id,
                    'success': False,
                    'error': f"异常: {str(e)}",
                    'retry_count': retry_count,
                    'duration': time.time() - start_time,
                    'channel': f"Local/{call_id:04d}@stress-call-flow/n"
                }
        finally:
            if client:
                ami_pool.return_connection(client)

    return {
        'call_id': call_id,
        'success': False,
        'error': "达到最大重试次数",
        'retry_count': retry_count,
        'duration': time.time() - start_time,
        'channel': f"Local/{call_id:04d}@stress-call-flow/n"
    }

# === STRESS TEST (精确版本) ===
def stress_test_accurate_calls(num_calls, max_workers=200, max_retries=1, retry_delay=0.5):
    """
    精确的并发呼叫测试 - 确保准确的并发数
    """
    global ami_pool
    print(f"🎯 发起精确的 {num_calls} 并发呼叫")
    print(f"🧵 线程: {max_workers} | 🔄 重试: {max_retries} | ⏱️ 间隔: {retry_delay}s")
    print(f"📊 预期通道数: {num_calls * 2} (Local通道 + 目标通道)")

    # 增加连接池大小以支持高并发
    pool_size = min(max_workers * 2, 200)
    ami_pool = AMIConnectionPool(ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT, AMI_USERNAME, AMI_PASSWORD, pool_size=pool_size)
    
    start_time = time.time()
    results = []
    success_count = 0

    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # 提交精确数量的任务
            futures = [executor.submit(make_call_accurate, i, max_retries, retry_delay) for i in range(1, num_calls + 1)]
            
            completed = 0
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=30)  # 减少超时时间
                    results.append(result)
                    completed += 1
                    
                    if result['success']:
                        success_count += 1
                    
                    # 每50个呼叫报告一次进度
                    if completed % 50 == 0:
                        print(f"📊 {completed}/{num_calls} | 成功: {success_count} | 成功率: {success_count/completed*100:.1f}%")
                        
                except Exception as e:
                    results.append({
                        'call_id': completed + 1,
                        'success': False,
                        'error': f"超时: {str(e)}",
                        'retry_count': 0,
                        'duration': 0,
                        'channel': f"Local/{completed + 1:04d}@stress-call-flow/n"
                    })
                    completed += 1

        # 详细统计
        total_duration = time.time() - start_time
        success_rate = success_count / num_calls * 100 if num_calls > 0 else 0
        failed_count = num_calls - success_count

        print(f"\n" + "="*60)
        print(f"📊 精确并发呼叫测试结果")
        print(f"="*60)
        print(f"🎯 目标呼叫数: {num_calls}")
        print(f"✅ 成功呼叫数: {success_count}")
        print(f"❌ 失败呼叫数: {failed_count}")
        print(f"📈 成功率: {success_rate:.1f}%")
        print(f"⏱️  总耗时: {total_duration:.2f} 秒")
        print(f"⚡ 发起速率: {num_calls/total_duration:.2f} 呼叫/秒")
        print(f"📊 预期通道数: {success_count * 2} (Local + 目标)")
        print(f"="*60)

        # 显示失败原因统计
        if failed_count > 0:
            error_stats = {}
            for result in results:
                if not result['success'] and result['error']:
                    error_type = result['error'].split(':')[0] if ':' in result['error'] else result['error']
                    error_stats[error_type] = error_stats.get(error_type, 0) + 1
            
            print(f"❌ 失败原因统计:")
            for error_type, count in error_stats.items():
                print(f"   {error_type}: {count} 次")

        return results

    finally:
        if ami_pool:
            ami_pool.close_all()

# === CLI ===
def parse_args():
    parser = argparse.ArgumentParser(description="Asterisk 精确并发呼叫测试")
    parser.add_argument('--calls', '-c', type=int, default=100, help='并发呼叫数')
    parser.add_argument('--workers', '-w', type=int, default=200, help='工作线程数')
    parser.add_argument('--retries', '-r', type=int, default=1, help='重试次数')
    parser.add_argument('--delay', '-d', type=float, default=0.5, help='重试间隔')
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    print("=== Asterisk 精确并发呼叫测试 ===")
    
    try:
        results = stress_test_accurate_calls(
            num_calls=args.calls,
            max_workers=args.workers,
            max_retries=args.retries,
            retry_delay=args.delay
        )
        print(f"\n👋 测试完成!")
    except KeyboardInterrupt:
        print("\n🛑 用户中断")
    except Exception as e:
        print(f"\n💥 错误: {e}")
