#!/usr/bin/env python3
"""
使用subprocess的并行软电话启动器
每个软电话在独立进程中运行，避免端口冲突
"""

import subprocess, time, signal, sys, argparse
from concurrent.futures import ThreadPoolExecutor
from src.db.database import get_connection_pool, close_connection_pool, execute_db_operation
from src.db.db_operations import (create_softphone_registration_table, clear_softphone_registration_table, 
                                get_softphone_registration_stats, record_softphone_registration_status)
from src.utils.config import LOCAL_IP, SIP_PORT, RTP_LOW, RTP_HIGH, VENV_PATH, ASTERISK_SERVER_IP, SIP_PASSWORD

class SoftphoneManager:
    def __init__(self):
        self.processes = []
        self.running = True
        self.failed_endpoints = []  # 记录失败的端点
        self.successful_endpoints = []  # 记录成功的端点
        
        # 设置信号处理
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        
        # 初始化数据库
        self.init_database()
    
    def init_database(self):
        """初始化数据库连接和表"""
        try:
            print("初始化数据库连接...")
            get_connection_pool()
            
            print("创建软电话注册状态表...")
            execute_db_operation(create_softphone_registration_table)
            
            print("清空软电话注册状态表...")
            execute_db_operation(clear_softphone_registration_table)
            
            print("数据库初始化完成")
            
        except Exception as e:
            print(f"数据库初始化失败: {e}")
            sys.exit(1)
    
    def signal_handler(self, signum, frame):
        """处理Ctrl+C信号"""
        print(f"\n收到信号 {signum}，正在关闭所有软电话进程...")
        self.running = False
        self.stop_all_processes()
        close_connection_pool()
        sys.exit(0)
    
    def start_single_softphone(self, username, password="password", server="192.168.10.181", port=5060, 
                              sip_port=None, rtp_low=None, rtp_high=None):
        """启动单个软电话进程并检查SIP注册状态"""
        try:
            cmd = [
                VENV_PATH,
                "-m",
                "src.softphone.softphone_single",
                "--username", str(username),
                "--password", password,
                "--server", server,
                "--port", str(port)
            ]
            
            # 添加端口参数
            if sip_port is not None:
                cmd.extend(["--sip-port", str(sip_port)])
            if rtp_low is not None:
                cmd.extend(["--rtp-low", str(rtp_low)])
            if rtp_high is not None:
                cmd.extend(["--rtp-high", str(rtp_high)])
            
            print(f"[{username}] 启动软电话进程...")
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                universal_newlines=True
            )
            
            # 将进程添加到管理列表
            self.processes.append((username, process))
            
            # 等待SIP注册完成（软电话最多等待15秒）
            time.sleep(18)
            
            # 检查进程是否还在运行
            if process.poll() is None:
                # 进程还在运行，说明注册成功
                print(f"[{username}] ✓ SIP注册成功")
                self.successful_endpoints.append(username)
                
                # 记录成功注册到数据库
                execute_db_operation(
                    record_softphone_registration_status,
                    username, server, port, sip_port, rtp_low, rtp_high,
                    "SUCCESS", None, process.pid
                )
                return True
            else:
                # 进程已退出，检查退出码和输出
                stdout, stderr = process.communicate()
                return_code = process.returncode
                
                if return_code == 0:
                    print(f"[{username}] ✓ 进程正常退出")
                    self.successful_endpoints.append(username)
                    
                    # 记录成功注册到数据库
                    execute_db_operation(
                        record_softphone_registration_status,
                        username, server, port, sip_port, rtp_low, rtp_high,
                        "SUCCESS", None, process.pid
                    )
                    return True
                elif return_code == 1:
                    # 检查stdout中是否有注册失败的消息
                    if f"SIP_REGISTRATION_FAILED:{username}" in stdout:
                        print(f"[{username}] ✗ SIP注册失败")
                        self.failed_endpoints.append(username)
                        
                        # 记录失败注册到数据库
                        execute_db_operation(
                            record_softphone_registration_status,
                            username, server, port, sip_port, rtp_low, rtp_high,
                            "FAILED", "SIP注册失败", process.pid
                        )
                    else:
                        print(f"[{username}] ✗ 进程异常退出 (返回码: {return_code})")
                        self.failed_endpoints.append(username)
                        
                        # 记录异常退出到数据库
                        execute_db_operation(
                            record_softphone_registration_status,
                            username, server, port, sip_port, rtp_low, rtp_high,
                            "FAILED", f"进程异常退出，返回码: {return_code}", process.pid
                        )
                    return False
                else:
                    print(f"[{username}] ✗ 进程异常退出 (返回码: {return_code})")
                    self.failed_endpoints.append(username)
                    
                    # 记录异常退出到数据库
                    execute_db_operation(
                        record_softphone_registration_status,
                        username, server, port, sip_port, rtp_low, rtp_high,
                        "FAILED", f"进程异常退出，返回码: {return_code}", process.pid
                    )
                    
                    if stdout.strip():
                        print(f"[{username}] stdout: {stdout.strip()}")
                    if stderr.strip():
                        print(f"[{username}] stderr: {stderr.strip()}")
                    return False
                
        except Exception as e:
            print(f"[{username}] 启动软电话进程时发生错误: {e}")
            
            # 记录异常到数据库
            execute_db_operation(
                record_softphone_registration_status,
                username, server, port, sip_port, rtp_low, rtp_high,
                "FAILED", str(e), None
            )
            return False

    def start_softphones_concurrent(self, start_username, end_username, password, 
                                   server, port, max_workers):
        """并发启动软电话进程"""
        print(f"准备启动 {end_username - start_username + 1} 个软电话进程...")
        print(f"用户名范围: {start_username} 到 {end_username}")
        print(f"服务器: {server}:{port}")
        print(f"最大并发数: {max_workers}")
        
        # 创建参数列表，为每个软电话分配不同的端口
        params = []
        base_sip_port = 5060
        base_rtp_port = 10000
        
        for i, username in enumerate(range(start_username, end_username + 1)):
            # 为每个软电话分配不同的端口
            sip_port = base_sip_port + i
            rtp_low = base_rtp_port + (i * 2)
            rtp_high = rtp_low + 1
            
            params.append((username, password, server, port, sip_port, rtp_low, rtp_high))
        
        # 使用线程池执行
        start_time = time.time()
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = []
            for username, pwd, srv, prt, sip_p, rtp_l, rtp_h in params:
                future = executor.submit(self.start_single_softphone, username, pwd, srv, prt, sip_p, rtp_l, rtp_h)
                futures.append(future)
            
            # 等待所有启动完成
            results = []
            for future in futures:
                try:
                    result = future.result(timeout=30)
                    results.append(result)
                except Exception as e:
                    print(f"软电话启动异常: {e}")
                    results.append(False)
        
        end_time = time.time()
        duration = end_time - start_time
        
        # 统计结果
        successful_starts = len(self.successful_endpoints)
        failed_starts = len(self.failed_endpoints)
        
        print(f"\n=== 并发启动完成 ===")
        print(f"总启动数: {len(params)}")
        print(f"成功启动: {successful_starts}")
        print(f"失败启动: {failed_starts}")
        print(f"总耗时: {duration:.2f} 秒")
        print(f"平均每个启动耗时: {duration/len(params):.2f} 秒")
        
        # 显示详细的失败端点列表
        if self.failed_endpoints:
            print(f"\n=== 失败的端点列表 ===")
            self.failed_endpoints.sort()
            
            # 按范围分组显示
            ranges = []
            start = self.failed_endpoints[0]
            end = start
            
            for i in range(1, len(self.failed_endpoints)):
                if self.failed_endpoints[i] == end + 1:
                    end = self.failed_endpoints[i]
                else:
                    if start == end:
                        ranges.append(str(start))
                    else:
                        ranges.append(f"{start}-{end}")
                    start = self.failed_endpoints[i]
                    end = start
            
            # 添加最后一个范围
            if start == end:
                ranges.append(str(start))
            else:
                ranges.append(f"{start}-{end}")
            
            print(f"失败端点: {', '.join(ranges)}")
            print(f"失败端点总数: {len(self.failed_endpoints)}")
        
        # 显示成功的端点范围（如果数量不多的话）
        if self.successful_endpoints and len(self.successful_endpoints) <= 50:
            print(f"\n=== 成功的端点列表 ===")
            self.successful_endpoints.sort()
            print(f"成功端点: {', '.join(map(str, self.successful_endpoints))}")
        
        # 显示数据库统计信息
        self.show_registration_stats()
        
        return successful_starts
    
    def show_registration_stats(self):
        """显示软电话注册统计信息"""
        try:
            stats = execute_db_operation(get_softphone_registration_stats)
            if stats:
                print(f"\n=== 数据库注册统计 ===")
                print(f"总尝试数: {stats['total_attempts']}")
                print(f"成功注册: {stats['successful_registrations']}")
                print(f"失败注册: {stats['failed_registrations']}")
                print(f"超时注册: {stats['timeout_registrations']}")
                
                if stats['total_attempts'] > 0:
                    success_rate = (stats['successful_registrations'] / stats['total_attempts']) * 100
                    print(f"成功率: {success_rate:.1f}%")
            else:
                print("\n=== 数据库注册统计 ===")
                print("无法获取统计信息")
        except Exception as e:
            print(f"\n获取注册统计信息失败: {e}")
    
    def monitor_processes(self):
        """监控所有进程状态"""
        while self.running:
            active_processes = []
            exited_count = 0
            
            for username, process in self.processes:
                if process.poll() is None:
                    active_processes.append((username, process))
                else:
                    exited_count += 1
                    print(f"[{username}] 软电话进程已退出 (返回码: {process.returncode})")
            
            self.processes = active_processes
            
            if not self.processes:
                print("所有软电话进程已退出")
                break
            
            if exited_count > 0:
                print(f"当前运行中的软电话进程数量: {len(self.processes)}")
            
            time.sleep(5)
    
    def stop_all_processes(self):
        """停止所有软电话进程"""
        print("正在停止所有软电话进程...")
        for username, process in self.processes:
            try:
                if process.poll() is None:
                    process.terminate()
                    print(f"[{username}] 已发送终止信号")
            except Exception as e:
                print(f"[{username}] 停止软电话进程时发生错误: {e}")
        
        # 等待进程结束
        time.sleep(5)
        
        # 强制杀死仍在运行的进程
        for username, process in self.processes:
            try:
                if process.poll() is None:
                    process.kill()
                    print(f"[{username}] 已强制杀死")
            except Exception as e:
                print(f"[{username}] 强制杀死软电话进程时发生错误: {e}")

def main():
    parser = argparse.ArgumentParser(description='使用subprocess的并行软电话启动器')
    parser.add_argument('--start', '-s', type=int, default=1102,
                       help='起始用户名 (默认: 1102)')
    parser.add_argument('--end', '-e', type=int, default=1105,
                       help='结束用户名 (默认: 1105)')
    parser.add_argument('--password', '-p', default=SIP_PASSWORD,
                       help='SIP密码 (默认: {})'.format(SIP_PASSWORD))
    parser.add_argument('--server', '-S', default=ASTERISK_SERVER_IP,
                       help='Asterisk服务器IP (默认: {})'.format(ASTERISK_SERVER_IP))
    parser.add_argument('--port', '-P', type=int, default=SIP_PORT,
                       help='Asterisk服务器端口 (默认: {})'.format(SIP_PORT))
    parser.add_argument('--max-workers', '-w', type=int, default=5,
                       help='最大并发启动数 (默认: 5)')
    parser.add_argument('--monitor', '-m', action='store_true',
                       help='启动后持续监控进程状态')
    
    args = parser.parse_args()
    
    print("=== Subprocess 并行软电话启动器 ===")
    print(f"用户名范围: {args.start} - {args.end}")
    print(f"服务器: {LOCAL_IP}:{args.port}")
    print(f"最大并发数: {args.max_workers}")
    print("按 Ctrl+C 停止所有软电话进程")
    print("=" * 40)
    
    manager = SoftphoneManager()
    
    try:
        # 并发启动软电话
        successful = manager.start_softphones_concurrent(
            args.start, args.end, args.password, 
            args.server, args.port, args.max_workers
        )
        
        if successful > 0:
            print(f"\n成功启动 {successful} 个软电话进程")
            
            if args.monitor:
                print("开始监控进程状态...")
                manager.monitor_processes()
            else:
                print("所有软电话进程已启动，按 Ctrl+C 停止")
                while manager.running:
                    time.sleep(1)
        else:
            print("没有成功启动任何软电话进程")
            
    except KeyboardInterrupt:
        print("\n收到中断信号")
    except Exception as e:
        print(f"发生错误: {e}")
    finally:
        manager.stop_all_processes()
        print("程序退出")

if __name__ == "__main__":
    main()
