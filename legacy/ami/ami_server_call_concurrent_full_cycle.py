import threading
import time
import argparse
import queue
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from asterisk.ami import AMIClient, SimpleAction, EventListener
from datetime import datetime
from collections import defaultdict

# Import your config — if not available, define fallbacks
try:
    from src.utils.config import (
        DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY, DEFAULT_CALL_TIMEOUT,
        DEFAULT_MAX_WORKERS, ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT,
        AMI_USERNAME, AMI_PASSWORD
    )
except ImportError:
    # Fallback defaults
    DEFAULT_MAX_RETRIES = 3
    DEFAULT_RETRY_DELAY = 1.0
    DEFAULT_CALL_TIMEOUT = 60
    DEFAULT_MAX_WORKERS = 50
    ASTERISK_SERVER_IP = '127.0.0.1'
    ASTERISK_AMI_SERVER_PORT = 5038
    AMI_USERNAME = 'admin'
    AMI_PASSWORD = 'secret'

# Set up logging
logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)

# Global event tracking for call results
call_results = {}
call_events_lock = threading.Lock()

# AMI Connection Pool
class AMIConnectionPool:
    def __init__(self, host, port, username, password, pool_size=50):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.pool_size = pool_size
        self.connections = queue.Queue(maxsize=pool_size)
        self.lock = threading.Lock()

        # Pre-create connections
        for _ in range(pool_size):
            try:
                client = AMIClient(address=host, port=port)
                future = client.login(username=username, secret=password)
                response = future.response
                if response and response.status == 'Success':
                    self.connections.put(client)
                else:
                    print(f"❌ 预创建AMI连接失败: {getattr(response, 'message', '未知错误')}")
            except Exception as e:
                print(f"❌ 预创建AMI连接异常: {e}")

    def get_connection(self):
        """Get a valid AMI connection"""
        try:
            client = self.connections.get(timeout=5)
            try:
                ping_action = SimpleAction('Ping')
                future = client.send_action(ping_action)
                response = future.response
                if response and response.status == 'Success':
                    return client
                else:
                    raise Exception("Ping failed - connection invalid")
            except Exception:
                try:
                    client.logoff()
                except: pass
                raise Exception("Connection invalid")
        except queue.Empty:
            print("⚠️ 连接池耗尽，创建新连接...")
        except Exception as e:
            print(f"⚠️ 获取连接时异常: {e}")

        # Create new connection
        try:
            client = AMIClient(address=self.host, port=self.port)
            future = client.login(username=self.username, secret=self.password)
            response = future.response
            if response and response.status == 'Success':
                return client
            else:
                raise Exception(f"登录失败: {getattr(response, 'message', '无响应')}")
        except Exception as e:
            raise Exception(f"创建连接失败: {e}")

    def return_connection(self, client):
        """Return connection to pool"""
        try:
            self.connections.put(client, timeout=1)
        except queue.Full:
            try:
                client.logoff()
            except: pass

    def close_all(self):
        """Close all connections"""
        while not self.connections.empty():
            try:
                client = self.connections.get_nowait()
                client.logoff()
            except: pass

# Global pool
ami_pool = None

# Event listener to track real call success/failure
def ami_event_listener(event, **kwargs):
    """Track OriginateResponse and Hangup events to determine real call success"""
    event_name = event.name
    uniqueid = event.get('Uniqueid', '')
    action_id = event.get('ActionID', '')  # We'll set ActionID = call_id

    if not action_id.isdigit():
        return  # Not our stress test call

    call_id = int(action_id)

    with call_events_lock:
        if call_id not in call_results:
            call_results[call_id] = {
                'start_time': time.time(),
                'originate_status': None,
                'hangup_cause': None,
                'answered': False,
                'end_time': None,
                'duration': 0
            }

        if event_name == 'OriginateResponse':
            # This tells us if Asterisk accepted the originate request
            response = event.get('Response', '')
            reason = event.get('Reason', '')
            call_results[call_id]['originate_status'] = response
            if response != 'Success':
                call_results[call_id]['error'] = f"Originate失败: {reason}"

        elif event_name == 'Newchannel' and event.get('Channel', '').startswith('Local/'):
            # Call is being set up
            pass

        elif event_name == 'Newstate' and event.get('ChannelStateDesc') == 'Up':
            # Call was answered!
            call_results[call_id]['answered'] = True

        elif event_name == 'Hangup':
            # Call ended
            call_results[call_id]['hangup_cause'] = event.get('Cause-txt', 'Unknown')
            call_results[call_id]['end_time'] = time.time()
            call_results[call_id]['duration'] = call_results[call_id]['end_time'] - call_results[call_id]['start_time']

# Make call with retry and real success tracking
def make_call_with_retry(call_id, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY, call_timeout=DEFAULT_CALL_TIMEOUT):
    global ami_pool
    client = None
    retry_count = 0
    start_time = time.time()

    while retry_count <= max_retries:
        try:
            client = ami_pool.get_connection()

            # IMPORTANT: Use Local channel for scalability
            action = SimpleAction(
                'Originate',
                Channel='Local/1201@stress-call-flow/n',  # Virtual channel, no device limit
                Exten='1201',
                Context='stress-call-flow',
                Priority=1,
                CallerID=f'StressTest <{call_id}>',
                Timeout=30000,
                Async=True,
                ActionID=str(call_id)  # Critical: link events to this call
            )

            if retry_count == 0:
                print(f"[呼叫 {call_id}] 正在发起...")
            else:
                print(f"[呼叫 {call_id}] 第{retry_count}次重试...")

            future = client.send_action(action)
            response = future.response

            if response is None:
                raise Exception("无AMI响应")

            if response.status != 'Success':
                error_msg = f"AMI拒绝: {getattr(response, 'message', '未知原因')}"
                print(f"[呼叫 {call_id}] ❌ {error_msg}")
                if retry_count < max_retries:
                    retry_count += 1
                    time.sleep(retry_delay)
                    continue
                else:
                    ami_pool.return_connection(client)
                    return {
                        'call_id': call_id,
                        'success': False,
                        'error': error_msg,
                        'retry_count': retry_count,
                        'duration': time.time() - start_time,
                        'real_success': False
                    }

            # AMI accepted the request — now wait for real result via events
            ami_pool.return_connection(client)
            client = None

            # Wait for call to complete (with timeout)
            wait_start = time.time()
            while time.time() - wait_start < call_timeout:
                with call_events_lock:
                    if call_id in call_results:
                        cr = call_results[call_id]
                        if cr.get('end_time'):
                            # Call completed — determine if successful
                            success = cr.get('answered', False)
                            return {
                                'call_id': call_id,
                                'success': True,  # AMI accepted
                                'real_success': success,  # Actually answered
                                'error': None if success else f"未接通, 原因: {cr.get('hangup_cause', '未知')}",
                                'retry_count': retry_count,
                                'duration': cr['duration'],
                                'hangup_cause': cr.get('hangup_cause'),
                                'answered': success
                            }
                time.sleep(0.1)  # Don't busy-wait

            # Timeout waiting for call completion
            return {
                'call_id': call_id,
                'success': True,  # AMI accepted
                'real_success': False,
                'error': '超时未完成',
                'retry_count': retry_count,
                'duration': time.time() - start_time,
                'timeout': True
            }

        except Exception as e:
            print(f"[呼叫 {call_id}] ❌ 异常: {e}")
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
                    'real_success': False,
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
        'real_success': False,
        'error': "未知错误",
        'retry_count': retry_count,
        'duration': time.time() - start_time
    }

# Main stress test function
def stress_test_concurrent_calls(num_calls, max_workers=DEFAULT_MAX_WORKERS, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY, ami_host=ASTERISK_SERVER_IP, ami_port=ASTERISK_AMI_SERVER_PORT, ami_user=AMI_USERNAME, ami_secret=AMI_PASSWORD):
    global ami_pool, call_results
    call_results = {}  # Reset for new test

    print(f"🚀 准备发起 {num_calls} 个并发呼叫...")
    print(f"🌐 Asterisk: {ami_host}:{ami_port}")
    print(f"🧵 最大线程: {max_workers}")
    print(f"🔄 最大重试: {max_retries}")
    print(f"⏱️  重试间隔: {retry_delay}秒")
    print("=" * 60)

    # Initialize AMI connection pool
    print("🔗 初始化AMI连接池...")
    ami_pool = AMIConnectionPool(ami_host, ami_port, ami_user, ami_secret, pool_size=min(100, max_workers))
    print(f"✅ AMI连接池初始化完成 (大小: {ami_pool.pool_size})")

    # Create a single event listener client
    print("耳朵 正在监听AMI事件...")
    event_client = None
    try:
        event_client = AMIClient(address=ami_host, port=ami_port)
        login_future = event_client.login(username=ami_user, secret=ami_secret)
        login_response = login_future.response
        if not login_response or login_response.status != 'Success':
            raise Exception("事件监听器登录失败")

        # Add event listener
        event_client.add_event_listener(on_event=ami_event_listener)

        print("✅ 事件监听器已启动")
    except Exception as e:
        print(f"❌ 无法启动事件监听器: {e}")
        return None

    start_time = time.time()
    results = []
    failed_calls = []

    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [executor.submit(make_call_with_retry, i, max_retries, retry_delay, DEFAULT_CALL_TIMEOUT) for i in range(1, num_calls + 1)]

            completed_count = 0
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=DEFAULT_CALL_TIMEOUT + 10)
                    results.append(result)
                    completed_count += 1

                    if not result.get('real_success', False):
                        failed_calls.append(result)

                    if completed_count % 50 == 0:
                        print(f"📊 已完成 {completed_count}/{num_calls} 个呼叫...")

                except Exception as e:
                    print(f"❌ 获取结果异常: {e}")
                    failed_calls.append({
                        'call_id': completed_count + 1,
                        'success': False,
                        'real_success': False,
                        'error': f"结果异常: {str(e)}",
                        'retry_count': 0,
                        'duration': 0
                    })

        end_time = time.time()
        total_duration = end_time - start_time

        # Statistics
        am_success = [r for r in results if r['success']]  # AMI accepted
        real_success = [r for r in results if r.get('real_success', False)]  # Actually answered
        failed_calls_count = len(failed_calls)
        
        ami_accept_rate = (len(am_success) / num_calls) * 100 if num_calls > 0 else 0
        real_success_rate = (len(real_success) / num_calls) * 100 if num_calls > 0 else 0

        avg_duration = sum(r['duration'] for r in results if r['duration'] > 0) / len([r for r in results if r['duration'] > 0]) if results else 0

        print(f"\n🎉 === 压力测试完成 ===")
        print(f"📞 总呼叫数: {num_calls}")
        print(f"📨 AMI接受数: {len(am_success)} ({ami_accept_rate:.1f}%)")
        print(f"✅ 实际成功: {len(real_success)} ({real_success_rate:.1f}%)")
        print(f"❌ 失败呼叫: {failed_calls_count}")
        print(f"⏱️  总耗时: {total_duration:.2f} 秒")
        print(f"⚡ 平均耗时: {avg_duration:.2f} 秒/呼叫")
        print(f"📈 呼叫速率: {num_calls/total_duration:.2f} 呼叫/秒")

        if failed_calls:
            print(f"\n🚨 === 失败详情 ===")
            error_groups = defaultdict(list)
            for call in failed_calls:
                error = call.get('error', '未知错误')[:100]  # Truncate long errors
                error_groups[error].append(call['call_id'])

            for error, call_ids in error_groups.items():
                print(f"🔴 {error} (影响 {len(call_ids)} 个呼叫)")
                if len(call_ids) <= 5:
                    print(f"   ID: {call_ids}")
                else:
                    print(f"   ID: {call_ids[:5]} ... (+{len(call_ids)-5}个)")

        return {
            'total_calls': num_calls,
            'ami_accepted': len(am_success),
            'real_success': len(real_success),
            'failed_calls': failed_calls_count,
            'ami_accept_rate': ami_accept_rate,
            'real_success_rate': real_success_rate,
            'total_duration': total_duration,
            'avg_duration': avg_duration,
            'call_rate': num_calls/total_duration if total_duration > 0 else 0,
            'results': results
        }

    finally:
        # Cleanup
        if event_client:
            try:
                event_client.logoff()
            except: pass
        if ami_pool:
            print("🧹 清理AMI连接池...")
            ami_pool.close_all()
            print("✅ 清理完成")

# Argument parser
def parse_args():
    parser = argparse.ArgumentParser(description="Asterisk AMI 并发呼叫压力测试（真实成功追踪）")
    parser.add_argument('--calls', '-c', type=int, default=10, help='并发呼叫数量 (默认: 10)')
    parser.add_argument('--max-workers', '-w', type=int, default=DEFAULT_MAX_WORKERS, help='最大工作线程数')
    parser.add_argument('--max-retries', '-r', type=int, default=DEFAULT_MAX_RETRIES, help='最大重试次数')
    parser.add_argument('--retry-delay', '-d', type=float, default=DEFAULT_RETRY_DELAY, help='重试间隔秒数')
    parser.add_argument('--call-timeout', '-t', type=int, default=DEFAULT_CALL_TIMEOUT, help='呼叫超时时间')
    parser.add_argument('--host', '-H', default=ASTERISK_SERVER_IP, help='Asterisk服务器IP')
    parser.add_argument('--port', '-P', type=int, default=ASTERISK_AMI_SERVER_PORT, help='Asterisk AMI端口')
    parser.add_argument('--username', '-u', default=AMI_USERNAME, help='AMI用户名')
    parser.add_argument('--password', '-p', default=AMI_PASSWORD, help='AMI密码')
    parser.add_argument('--verbose', '-v', action='store_true', help='显示详细输出')
    return parser.parse_args()

# Main
if __name__ == "__main__":
    args = parse_args()

    print("📞 === Asterisk AMI 压力测试（真实成功追踪版） ===")
    print(f"🌐 服务器: {args.host}:{args.port}")
    print(f"👥 用户: {args.username}")
    print(f"📞 呼叫数: {args.calls}")
    print(f"🧵 线程数: {args.max_workers}")
    print(f"🔄 重试: {args.max_retries}次, 间隔{args.retry_delay}秒")
    print("=" * 60)

    try:
        result = stress_test_concurrent_calls(
            num_calls=args.calls,
            max_workers=args.max_workers,
            max_retries=args.max_retries,
            retry_delay=args.retry_delay,
            ami_host=args.host,
            ami_port=args.port,
            ami_user=args.username,
            ami_secret=args.password
        )

        if result:
            print(f"\n📈 === 测试总结 ===")
            print(f"⏰ 时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"✅ 真实成功率: {result['real_success_rate']:.1f}%")
            print(f"⚡ 速率: {result['call_rate']:.2f} 呼叫/秒")

            if args.verbose and result['results']:
                print(f"\n📋 === 详细结果（前10个） ===")
                for r in result['results'][:10]:
                    status = "✅ 成功" if r.get('real_success', False) else "❌ 失败"
                    duration = r.get('duration', 0)
                    error = r.get('error', '')
                    print(f"呼叫 {r['call_id']}: {status} (耗时: {duration:.2f}s) {error[:50]}")
                if len(result['results']) > 10:
                    print(f"... 还有 {len(result['results']) - 10} 个结果")

    except KeyboardInterrupt:
        print("\n🛑 测试被用户中断")
    except Exception as e:
        print(f"\n💥 测试过程中发生错误: {e}")
    finally:
        print("\n👋 测试完成")