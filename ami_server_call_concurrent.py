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
    DEFAULT_MAX_RETRIES = 3
    DEFAULT_RETRY_DELAY = 1.0
    DEFAULT_MAX_WORKERS = 100
    ASTERISK_SERVER_IP = '127.0.0.1'
    ASTERISK_AMI_SERVER_PORT = 5038
    AMI_USERNAME = 'admin'
    AMI_PASSWORD = 'secret'

logging.basicConfig(level=logging.WARNING)

# === CONNECTION POOL ===
class AMIConnectionPool:
    def __init__(self, host, port, username, password, pool_size=50):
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
            except: pass  # Silent fail — will create on demand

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
            except: pass

ami_pool = None

# === MAKE CALL ===
def make_call_with_retry(call_id, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
    global ami_pool
    client = None
    retry_count = 0
    start_time = time.time()

    while retry_count <= max_retries:
        try:
            client = ami_pool.get_connection()

            # ✅ USE LOCAL CHANNEL + YOUR WORKING CONTEXT
            action = SimpleAction(
                'Originate',
                Channel='Local/1201@stress-call-flow/n',  # ← Scalable
                Exten='1201',
                Context='stress-call-flow',              # ← Your working context
                Priority=1,
                CallerID=f'StressTest <{call_id}>',
                Timeout=30000,
                Async=True                               # ← Fast, non-blocking
            )

            response = client.send_action(action).response

            if not response:
                raise Exception("无响应")

            # ✅ ONLY Success = accepted by Asterisk
            if response.status == 'Success':
                ami_pool.return_connection(client)
                return {
                    'call_id': call_id,
                    'success': True,
                    'error': None,
                    'retry_count': retry_count,
                    'duration': time.time() - start_time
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
                        'duration': time.time() - start_time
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
                    'duration': time.time() - start_time
                }
        finally:
            if client:
                ami_pool.return_connection(client)

    return {
        'call_id': call_id,
        'success': False,
        'error': "达到最大重试次数",
        'retry_count': retry_count,
        'duration': time.time() - start_time
    }

# === STRESS TEST ===
def stress_test_concurrent_calls(num_calls, max_workers=DEFAULT_MAX_WORKERS, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
    global ami_pool
    print(f"🚀 发起 {num_calls} 并发呼叫")
    print(f"🧵 线程: {max_workers} | 🔄 重试: {max_retries} | ⏱️ 间隔: {retry_delay}s")

    ami_pool = AMIConnectionPool(ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT, AMI_USERNAME, AMI_PASSWORD, pool_size=max_workers)
    start_time = time.time()
    results = []

    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [executor.submit(make_call_with_retry, i, max_retries, retry_delay) for i in range(1, num_calls + 1)]
            
            completed = 0
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=60)
                    results.append(result)
                    completed += 1
                    if completed % 100 == 0:
                        success = sum(1 for r in results if r['success'])
                        print(f"📊 {completed}/{num_calls} | 成功: {success}")
                except Exception as e:
                    results.append({
                        'call_id': completed + 1,
                        'success': False,
                        'error': f"超时: {str(e)}",
                        'retry_count': 0,
                        'duration': 0
                    })

        # Summary
        success = [r for r in results if r['success']]
        total_duration = time.time() - start_time
        success_rate = len(success) / num_calls * 100 if num_calls > 0 else 0

        print(f"\n✅ 总呼叫: {num_calls}")
        print(f"🎉 AMI接受: {len(success)} ({success_rate:.1f}%)")
        print(f"⏱️  总耗时: {total_duration:.2f} 秒")
        print(f"⚡ 速率: {num_calls/total_duration:.2f} 呼叫/秒")

        return results

    finally:
        if ami_pool:
            ami_pool.close_all()

# === CLI ===
def parse_args():
    parser = argparse.ArgumentParser(description="Asterisk 压力测试 (简单模式)")
    parser.add_argument('--calls', '-c', type=int, default=100, help='并发呼叫数')
    parser.add_argument('--workers', '-w', type=int, default=50, help='工作线程数')
    parser.add_argument('--retries', '-r', type=int, default=3, help='重试次数')
    parser.add_argument('--delay', '-d', type=float, default=1.0, help='重试间隔')
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    print("=== Asterisk 压力测试 ===")
    
    try:
        results = stress_test_concurrent_calls(
            num_calls=args.calls,
            max_workers=args.workers,
            max_retries=args.retries,
            retry_delay=args.delay
        )
        print(f"\n👋 完成!")
    except KeyboardInterrupt:
        print("\n🛑 用户中断")
    except Exception as e:
        print(f"\n💥 错误: {e}")