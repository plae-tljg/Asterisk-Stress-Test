import asyncio, time, argparse, sys
from concurrent.futures import ThreadPoolExecutor
from src.utils.config import (DEFAULT_NUM_CONCURRENT_CALLS, DEFAULT_CALL_FROM_START_EXT, DEFAULT_CALL_TO_EXT, 
                             DEFAULT_MAX_WORKERS, DEFAULT_MAX_RETRIES, DEFAULT_RETRY_DELAY, ASTERISK_SERVER_IP, ASTERISK_SERVER_PORT)
from src.ami.single_call import make_single_call_sync

async def stress_test_asterisk(
    num_concurrent_calls=DEFAULT_NUM_CONCURRENT_CALLS,
    call_from_start_ext=DEFAULT_CALL_FROM_START_EXT,
    call_to_ext=DEFAULT_CALL_TO_EXT,
    max_workers=DEFAULT_MAX_WORKERS,
    max_retries=DEFAULT_MAX_RETRIES,
    retry_delay=DEFAULT_RETRY_DELAY,
    server_ip=ASTERISK_SERVER_IP,
    server_port=ASTERISK_SERVER_PORT
):
    """使用线程池实现真正的并发呼叫"""
    print(f"准备发起 {num_concurrent_calls} 个并发呼叫...")
    print(f"Asterisk服务器: {server_ip}:{server_port}")
    print(f"使用分机范围: {call_from_start_ext} 到 {call_from_start_ext + num_concurrent_calls - 1}")
    print(f"目标分机: {call_to_ext}")
    print(f"线程池最大工作线程数: {max_workers}")
    print(f"最大重试次数: {max_retries}")
    print(f"重试间隔: {retry_delay}秒")

    # 创建呼叫参数列表
    call_params = []
    for i in range(num_concurrent_calls):
        caller_ext = call_from_start_ext + i
        call_params.append((caller_ext, call_to_ext))

    # 使用线程池执行并发呼叫
    start_time = time.time()
    failed_callers = []  # 记录失败的呼叫者

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        for caller_ext, callee_ext in call_params:
            future = executor.submit(make_single_call_sync, caller_ext, callee_ext, max_retries, retry_delay, server_ip, server_port)
            futures.append((future, caller_ext, callee_ext))

        results = []
        for future, caller_ext, callee_ext in futures:
            try:
                result = future.result(timeout=60)  # 60秒超时
                results.append(result)
                if not result:
                    failed_callers.append(caller_ext)
            except Exception as e:
                print(f"呼叫执行异常: {e} - 呼叫者: {caller_ext}")
                results.append(False)
                failed_callers.append(caller_ext)

    end_time = time.time()
    duration = end_time - start_time

    # 统计结果
    successful_calls = sum(results)
    failed_calls = len(results) - successful_calls

    print(f"\n=== 并发呼叫测试完成 ===")
    print(f"总呼叫数: {num_concurrent_calls}")
    print(f"成功呼叫: {successful_calls}")
    print(f"失败呼叫: {failed_calls}")
    print(f"总耗时: {duration:.2f} 秒")
    print(f"平均每个呼叫耗时: {duration/num_concurrent_calls:.2f} 秒")
    
    # 显示失败的呼叫者
    if failed_callers:
        print(f"\n=== 失败呼叫者列表 ===")
        print(f"失败呼叫者数量: {len(failed_callers)}")
        print(f"失败呼叫者: {', '.join(map(str, failed_callers))}")
        
        # 按范围分组显示
        if len(failed_callers) > 20:
            print(f"\n失败呼叫者范围:")
            failed_callers.sort()
            ranges = []
            start = failed_callers[0]
            end = start
            
            for i in range(1, len(failed_callers)):
                if failed_callers[i] == end + 1:
                    end = failed_callers[i]
                else:
                    if start == end:
                        ranges.append(str(start))
                    else:
                        ranges.append(f"{start}-{end}")
                    start = failed_callers[i]
                    end = start
            
            if start == end:
                ranges.append(str(start))
            else:
                ranges.append(f"{start}-{end}")
            
            print(f"失败范围: {', '.join(ranges)}")
    else:
        print(f"\n✅ 所有呼叫都成功了！")

def parse_args():
    parser = argparse.ArgumentParser(description="Asterisk AMI 并发呼叫压力测试")
    parser.add_argument('--start', '-s', type=int, default=DEFAULT_CALL_FROM_START_EXT, 
                       help='起始分机号 (默认: {})'.format(DEFAULT_CALL_FROM_START_EXT))
    parser.add_argument('--end', '-e', type=int, 
                       default=DEFAULT_CALL_FROM_START_EXT + DEFAULT_NUM_CONCURRENT_CALLS - 1, 
                       help='结束分机号（包含）(默认: {})'.format(DEFAULT_CALL_FROM_START_EXT + DEFAULT_NUM_CONCURRENT_CALLS - 1))
    parser.add_argument('--to', '-t', type=str, default=DEFAULT_CALL_TO_EXT, 
                       help='目标分机号 (默认: {})'.format(DEFAULT_CALL_TO_EXT))
    parser.add_argument('--max-workers', '-w', type=int, default=DEFAULT_MAX_WORKERS, 
                       help='线程池最大工作线程数 (默认: {})'.format(DEFAULT_MAX_WORKERS))
    parser.add_argument('--max-retries', '-r', type=int, default=DEFAULT_MAX_RETRIES, 
                       help='最大重试次数 (默认: {})'.format(DEFAULT_MAX_RETRIES))
    parser.add_argument('--retry-delay', '-d', type=int, default=DEFAULT_RETRY_DELAY, 
                       help='重试间隔秒数 (默认: {})'.format(DEFAULT_RETRY_DELAY))
    parser.add_argument('--server', '-S', default=ASTERISK_SERVER_IP, 
                       help='Asterisk服务器IP (默认: {})'.format(ASTERISK_SERVER_IP))
    parser.add_argument('--server-port', '-P', type=int, default=ASTERISK_SERVER_PORT, 
                       help='Asterisk服务器端口 (默认: {})'.format(ASTERISK_SERVER_PORT))
    args = parser.parse_args()
    return args

if __name__ == "__main__":
    args = parse_args()
    
    # 验证参数
    if args.start > args.end:
        print("错误: 起始分机号不能大于结束分机号")
        sys.exit(1)
    
    num_concurrent_calls = args.end - args.start + 1
    
    print("=== Asterisk AMI 并发呼叫压力测试 ===")
    print(f"Asterisk服务器: {args.server}:{args.server_port}")
    print(f"分机范围: {args.start} - {args.end}")
    print(f"目标分机: {args.to}")
    print(f"最大并发数: {args.max_workers}")
    print(f"最大重试次数: {args.max_retries}")
    print(f"重试间隔: {args.retry_delay}秒")
    print("=" * 40)
    
    asyncio.run(
        stress_test_asterisk(
            num_concurrent_calls=num_concurrent_calls,
            call_from_start_ext=args.start,
            call_to_ext=args.to,
            max_workers=args.max_workers,
            max_retries=args.max_retries,
            retry_delay=args.retry_delay,
            server_ip=args.server,
            server_port=args.server_port
        )
    )
