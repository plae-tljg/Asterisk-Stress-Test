#!/usr/bin/env python3

"""
内存数据结构系统启动脚本
启动后台数据库写入进程和FastAGI服务器
"""

import subprocess
import time
import signal
import sys
import os
from datetime import datetime

class MemorySystemManager:
    """内存数据结构系统管理器"""
    
    def __init__(self):
        self.background_writer_process = None
        self.fastagi_process = None
        self.running = False
        
    def start_background_writer(self):
        """启动后台数据库写入进程"""
        try:
            print("启动后台数据库写入进程...")
            self.background_writer_process = subprocess.Popen([
                sys.executable, 'background_db_writer.py'
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            
            # 等待一下确保进程启动
            time.sleep(2)
            
            if self.background_writer_process.poll() is None:
                print("✅ 后台数据库写入进程启动成功")
                return True
            else:
                print("❌ 后台数据库写入进程启动失败")
                return False
                
        except Exception as e:
            print(f"❌ 启动后台数据库写入进程时发生错误: {e}")
            return False
    
    def start_fastagi_server(self):
        """启动FastAGI服务器"""
        try:
            print("启动FastAGI服务器...")
            self.fastagi_process = subprocess.Popen([
                sys.executable, 'fastagi_concurrent_memory.py'
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            
            # 等待一下确保进程启动
            time.sleep(2)
            
            if self.fastagi_process.poll() is None:
                print("✅ FastAGI服务器启动成功")
                return True
            else:
                print("❌ FastAGI服务器启动失败")
                return False
                
        except Exception as e:
            print(f"❌ 启动FastAGI服务器时发生错误: {e}")
            return False
    
    def start_system(self):
        """启动整个系统"""
        print("=" * 60)
        print("启动内存数据结构系统")
        print("=" * 60)
        
        # 启动后台数据库写入进程
        if not self.start_background_writer():
            print("❌ 系统启动失败：后台数据库写入进程启动失败")
            return False
        
        # 启动FastAGI服务器
        if not self.start_fastagi_server():
            print("❌ 系统启动失败：FastAGI服务器启动失败")
            self.stop_background_writer()
            return False
        
        self.running = True
        print("=" * 60)
        print("✅ 内存数据结构系统启动成功")
        print("=" * 60)
        print("系统组件:")
        print("  - 后台数据库写入进程 (PID: {})".format(self.background_writer_process.pid))
        print("  - FastAGI服务器 (PID: {})".format(self.fastagi_process.pid))
        print("")
        print("按 Ctrl+C 停止系统")
        print("=" * 60)
        
        return True
    
    def stop_background_writer(self):
        """停止后台数据库写入进程"""
        if self.background_writer_process:
            try:
                print("停止后台数据库写入进程...")
                self.background_writer_process.terminate()
                self.background_writer_process.wait(timeout=10)
                print("✅ 后台数据库写入进程已停止")
            except subprocess.TimeoutExpired:
                print("⚠️ 后台数据库写入进程未响应，强制终止...")
                self.background_writer_process.kill()
                self.background_writer_process.wait()
                print("✅ 后台数据库写入进程已强制终止")
            except Exception as e:
                print(f"❌ 停止后台数据库写入进程时发生错误: {e}")
            finally:
                self.background_writer_process = None
    
    def stop_fastagi_server(self):
        """停止FastAGI服务器"""
        if self.fastagi_process:
            try:
                print("停止FastAGI服务器...")
                self.fastagi_process.terminate()
                self.fastagi_process.wait(timeout=10)
                print("✅ FastAGI服务器已停止")
            except subprocess.TimeoutExpired:
                print("⚠️ FastAGI服务器未响应，强制终止...")
                self.fastagi_process.kill()
                self.fastagi_process.wait()
                print("✅ FastAGI服务器已强制终止")
            except Exception as e:
                print(f"❌ 停止FastAGI服务器时发生错误: {e}")
            finally:
                self.fastagi_process = None
    
    def stop_system(self):
        """停止整个系统"""
        print("\n" + "=" * 60)
        print("停止内存数据结构系统...")
        print("=" * 60)
        
        self.running = False
        
        # 停止FastAGI服务器
        self.stop_fastagi_server()
        
        # 停止后台数据库写入进程
        self.stop_background_writer()
        
        print("=" * 60)
        print("✅ 内存数据结构系统已停止")
        print("=" * 60)
    
    def signal_handler(self, signum, frame):
        """信号处理器"""
        print(f"\n收到信号 {signum}，正在停止系统...")
        self.stop_system()
        sys.exit(0)
    
    def run(self):
        """运行系统"""
        # 注册信号处理器
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        
        # 启动系统
        if not self.start_system():
            print("❌ 系统启动失败")
            return False
        
        try:
            # 监控进程状态
            while self.running:
                time.sleep(5)
                
                # 检查后台数据库写入进程
                if self.background_writer_process and self.background_writer_process.poll() is not None:
                    print("❌ 后台数据库写入进程意外退出")
                    self.stop_system()
                    return False
                
                # 检查FastAGI服务器
                if self.fastagi_process and self.fastagi_process.poll() is not None:
                    print("❌ FastAGI服务器意外退出")
                    self.stop_system()
                    return False
                
        except KeyboardInterrupt:
            print("\n收到中断信号，正在停止系统...")
            self.stop_system()
        
        return True

def main():
    """主函数"""
    # 检查当前目录
    if not os.path.exists('fastagi_concurrent_memory.py'):
        print("❌ 错误：请在包含 fastagi_concurrent_memory.py 的目录中运行此脚本")
        sys.exit(1)
    
    if not os.path.exists('background_db_writer.py'):
        print("❌ 错误：请在包含 background_db_writer.py 的目录中运行此脚本")
        sys.exit(1)
    
    # 创建并运行系统管理器
    manager = MemorySystemManager()
    success = manager.run()
    
    if success:
        print("系统正常退出")
        sys.exit(0)
    else:
        print("系统异常退出")
        sys.exit(1)

if __name__ == '__main__':
    main()
