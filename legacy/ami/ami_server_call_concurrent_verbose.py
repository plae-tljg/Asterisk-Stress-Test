import threading
import time
import argparse
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from asterisk.ami import AMIClient, SimpleAction
import queue
import logging
from datetime import datetime
import os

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

# === LOGGING SETUP ===
def setup_verbose_logging():
    """设置详细的日志记录"""
    # 创建日志目录
    log_dir = "log"
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)
    
    # 生成带时间戳的日志文件名
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = os.path.join(log_dir, f"ami_stress_test_verbose_{timestamp}.log")
    
    # 配置日志格式
    log_format = '%(asctime)s - %(levelname)s - [%(threadName)s] - %(message)s'
    
    # 设置根日志器
    logging.basicConfig(
        level=logging.DEBUG,
        format=log_format,
        handlers=[
            logging.FileHandler(log_file, encoding='utf-8'),
            logging.StreamHandler()  # 同时输出到控制台
        ]
    )
    
    # 设置控制台日志级别为INFO，文件日志级别为DEBUG
    console_handler = logging.getLogger().handlers[1]
    console_handler.setLevel(logging.INFO)
    
    logger = logging.getLogger(__name__)
    logger.info(f"详细日志将保存到: {log_file}")
    return logger, log_file

logger, log_file = setup_verbose_logging()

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
        logger.info(f"AMI连接池初始化完成: {pool_size}个连接, 目标: {host}:{port}")

    def _init_connections(self):
        successful_connections = 0
        for i in range(self.pool_size):
            try:
                logger.debug(f"正在创建第{i+1}个AMI连接...")
                client = AMIClient(address=self.host, port=self.port)
                future = client.login(username=self.username, secret=self.password)
                
                if future.response and future.response.status == 'Success':
                    self.connections.put(client)
                    successful_connections += 1
                    logger.debug(f"AMI连接{i+1}创建成功")
                else:
                    logger.warning(f"AMI连接{i+1}登录失败: {getattr(future.response, 'message', '无响应')}")
            except Exception as e:
                logger.error(f"AMI连接{i+1}创建异常: {e}")
        
        logger.info(f"AMI连接池预创建完成: {successful_connections}/{self.pool_size}个连接成功")

    def get_connection(self):
        try:
            client = self.connections.get_nowait()
            logger.debug(f"从连接池获取连接成功，剩余连接数: {self.connections.qsize()}")
            return client
        except queue.Empty:
            logger.warning("连接池为空，创建新连接...")
            try:
                client = AMIClient(address=self.host, port=self.port)
                future = client.login(username=self.username, secret=self.password)
                
                if future.response and future.response.status == 'Success':
                    logger.info("新AMI连接创建成功")
                    return client
                else:
                    error_msg = getattr(future.response, 'message', '无响应')
                    logger.error(f"新AMI连接登录失败: {error_msg}")
                    raise Exception(f"无法登录AMI: {error_msg}")
            except Exception as e:
                logger.error(f"创建新AMI连接异常: {e}")
                raise Exception(f"无法创建AMI连接: {e}")

    def return_connection(self, client):
        try:
            self.connections.put_nowait(client)
            logger.debug(f"连接已归还到池中，当前连接数: {self.connections.qsize()}")
        except queue.Full:
            logger.warning("连接池已满，关闭多余连接")
            try:
                client.logoff()
            except:
                pass

    def close_all(self):
        logger.info("正在关闭所有AMI连接...")
        closed_count = 0
        while not self.connections.empty():
            try:
                client = self.connections.get_nowait()
                client.logoff()
                closed_count += 1
            except:
                pass
        logger.info(f"已关闭{closed_count}个AMI连接")

ami_pool = None

# === MAKE CALL ===
def make_call_with_retry(call_id, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
    global ami_pool
    client = None
    retry_count = 0
    start_time = time.time()
    
    logger.info(f"[呼叫{call_id}] 开始发起呼叫，最大重试次数: {max_retries}")

    while retry_count <= max_retries:
        try:
            logger.debug(f"[呼叫{call_id}] 第{retry_count}次尝试，获取AMI连接...")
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
            
            logger.debug(f"[呼叫{call_id}] 发送AMI Originate动作: {action}")

            response = client.send_action(action).response
            
            logger.debug(f"[呼叫{call_id}] AMI响应原始数据: {response}")
            
            if not response:
                logger.error(f"[呼叫{call_id}] AMI无响应")
                raise Exception("无响应")

            # 详细记录响应信息
            logger.info(f"[呼叫{call_id}] AMI响应状态: {response.status}")
            logger.debug(f"[呼叫{call_id}] AMI响应完整信息:")
            logger.debug(f"  - Status: {response.status}")
            logger.debug(f"  - Message: {getattr(response, 'message', 'N/A')}")
            logger.debug(f"  - Response: {getattr(response, 'response', 'N/A')}")
            logger.debug(f"  - ActionID: {getattr(response, 'actionid', 'N/A')}")
            logger.debug(f"  - 响应类型: {type(response)}")
            logger.debug(f"  - 响应字符串表示: {str(response)}")
            
            # 尝试获取更多响应详情
            try:
                if hasattr(response, '__dict__'):
                    response_dict = vars(response)
                    logger.debug(f"[呼叫{call_id}] 响应字典: {response_dict}")
                else:
                    logger.debug(f"[呼叫{call_id}] 响应对象没有__dict__属性")
            except Exception as e:
                logger.debug(f"[呼叫{call_id}] 无法获取响应字典: {e}")
            
            # 尝试获取所有属性
            try:
                attrs = [attr for attr in dir(response) if not attr.startswith('_')]
                logger.debug(f"[呼叫{call_id}] 响应对象属性: {attrs}")
            except Exception as e:
                logger.debug(f"[呼叫{call_id}] 无法获取响应属性: {e}")

            # ✅ ONLY Success = accepted by Asterisk
            if response.status == 'Success':
                ami_pool.return_connection(client)
                duration = time.time() - start_time
                logger.info(f"[呼叫{call_id}] ✅ 呼叫成功! 重试次数: {retry_count}, 耗时: {duration:.2f}秒")
                return {
                    'call_id': call_id,
                    'success': True,
                    'error': None,
                    'retry_count': retry_count,
                    'duration': duration
                }
            else:
                error_msg = getattr(response, 'message', '未知错误')
                logger.warning(f"[呼叫{call_id}] AMI拒绝呼叫: {error_msg}")
                
                if retry_count < max_retries:
                    retry_count += 1
                    logger.info(f"[呼叫{call_id}] 准备第{retry_count}次重试，等待{retry_delay}秒...")
                    time.sleep(retry_delay)
                    continue
                else:
                    ami_pool.return_connection(client)
                    duration = time.time() - start_time
                    logger.error(f"[呼叫{call_id}] ❌ 达到最大重试次数，呼叫失败: {error_msg}")
                    return {
                        'call_id': call_id,
                        'success': False,
                        'error': f"AMI拒绝: {error_msg}",
                        'retry_count': retry_count,
                        'duration': duration
                    }

        except Exception as e:
            logger.error(f"[呼叫{call_id}] 异常: {str(e)}")
            logger.debug(f"[呼叫{call_id}] 异常详情:", exc_info=True)
            
            if retry_count < max_retries:
                retry_count += 1
                logger.info(f"[呼叫{call_id}] 异常后准备第{retry_count}次重试，等待{retry_delay}秒...")
                time.sleep(retry_delay)
                continue
            else:
                if client:
                    ami_pool.return_connection(client)
                duration = time.time() - start_time
                logger.error(f"[呼叫{call_id}] ❌ 异常后达到最大重试次数，呼叫失败")
                return {
                    'call_id': call_id,
                    'success': False,
                    'error': f"异常: {str(e)}",
                    'retry_count': retry_count,
                    'duration': duration
                }
        finally:
            if client:
                ami_pool.return_connection(client)

    duration = time.time() - start_time
    logger.error(f"[呼叫{call_id}] ❌ 循环结束，呼叫失败")
    return {
        'call_id': call_id,
        'success': False,
        'error': "达到最大重试次数",
        'retry_count': retry_count,
        'duration': duration
    }

# === STRESS TEST ===
def stress_test_concurrent_calls(num_calls, max_workers=DEFAULT_MAX_WORKERS, max_retries=DEFAULT_MAX_RETRIES, retry_delay=DEFAULT_RETRY_DELAY):
    global ami_pool
    logger.info(f"🚀 开始压力测试: {num_calls}个并发呼叫")
    logger.info(f"🧵 线程数: {max_workers} | 🔄 重试次数: {max_retries} | ⏱️ 重试间隔: {retry_delay}s")
    logger.info(f"📊 详细日志文件: {log_file}")

    ami_pool = AMIConnectionPool(ASTERISK_SERVER_IP, ASTERISK_AMI_SERVER_PORT, AMI_USERNAME, AMI_PASSWORD, pool_size=max_workers)
    start_time = time.time()
    results = []

    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            logger.info(f"创建线程池执行器，最大工作线程: {max_workers}")
            futures = [executor.submit(make_call_with_retry, i, max_retries, retry_delay) for i in range(1, num_calls + 1)]
            logger.info(f"已提交{len(futures)}个呼叫任务到线程池")
            
            completed = 0
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=60)
                    results.append(result)
                    completed += 1
                    
                    if completed % 10 == 0:  # 每10个呼叫报告一次进度
                        success = sum(1 for r in results if r['success'])
                        logger.info(f"📊 进度: {completed}/{num_calls} | 成功: {success} | 成功率: {success/completed*100:.1f}%")
                    
                    # 记录每个呼叫的详细结果
                    if result['success']:
                        logger.debug(f"呼叫{result['call_id']}成功: 重试{result['retry_count']}次, 耗时{result['duration']:.2f}秒")
                    else:
                        logger.debug(f"呼叫{result['call_id']}失败: {result['error']}, 重试{result['retry_count']}次, 耗时{result['duration']:.2f}秒")
                        
                except Exception as e:
                    logger.error(f"获取呼叫结果异常: {str(e)}")
                    results.append({
                        'call_id': completed + 1,
                        'success': False,
                        'error': f"超时: {str(e)}",
                        'retry_count': 0,
                        'duration': 0
                    })

        # Summary
        success = [r for r in results if r['success']]
        failed = [r for r in results if not r['success']]
        total_duration = time.time() - start_time
        success_rate = len(success) / num_calls * 100 if num_calls > 0 else 0

        logger.info(f"\n✅ 压力测试完成!")
        logger.info(f"📞 总呼叫数: {num_calls}")
        logger.info(f"🎉 成功呼叫: {len(success)} ({success_rate:.1f}%)")
        logger.info(f"❌ 失败呼叫: {len(failed)} ({100-success_rate:.1f}%)")
        logger.info(f"⏱️  总耗时: {total_duration:.2f} 秒")
        logger.info(f"⚡ 呼叫速率: {num_calls/total_duration:.2f} 呼叫/秒")
        
        # 重试统计
        retry_stats = {}
        for result in results:
            retry_count = result['retry_count']
            retry_stats[retry_count] = retry_stats.get(retry_count, 0) + 1
        
        logger.info(f"🔄 重试统计:")
        for retry_count in sorted(retry_stats.keys()):
            logger.info(f"  - {retry_count}次重试: {retry_stats[retry_count]}个呼叫")
        
        # 错误统计
        error_stats = {}
        for result in failed:
            error = result['error']
            error_stats[error] = error_stats.get(error, 0) + 1
        
        logger.info(f"❌ 错误统计:")
        for error, count in error_stats.items():
            logger.info(f"  - {error}: {count}次")

        return results

    finally:
        if ami_pool:
            ami_pool.close_all()

# === CLI ===
def parse_args():
    parser = argparse.ArgumentParser(description="Asterisk 压力测试 (详细日志模式)")
    parser.add_argument('--calls', '-c', type=int, default=100, help='并发呼叫数')
    parser.add_argument('--workers', '-w', type=int, default=50, help='工作线程数')
    parser.add_argument('--retries', '-r', type=int, default=3, help='重试次数')
    parser.add_argument('--delay', '-d', type=float, default=1.0, help='重试间隔')
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()
    logger.info("=== Asterisk 压力测试 (详细日志模式) ===")
    logger.info(f"参数: 呼叫数={args.calls}, 线程数={args.workers}, 重试次数={args.retries}, 重试间隔={args.delay}s")
    
    try:
        results = stress_test_concurrent_calls(
            num_calls=args.calls,
            max_workers=args.workers,
            max_retries=args.retries,
            retry_delay=args.delay
        )
        logger.info(f"\n👋 测试完成! 详细日志已保存到: {log_file}")
    except KeyboardInterrupt:
        logger.info("\n🛑 用户中断测试")
    except Exception as e:
        logger.error(f"\n💥 测试异常: {e}", exc_info=True)
