#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
系统监控数据图表生成器
从CSV文件生成系统监控数据的PNG图表
"""

import os
import sys
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from datetime import datetime
import argparse
import glob

# 设置中文字体和图表样式
plt.rcParams['font.sans-serif'] = ['DejaVu Sans', 'SimHei', 'Arial Unicode MS', 'Liberation Sans']
plt.rcParams['axes.unicode_minus'] = False
plt.rcParams['figure.figsize'] = [12, 8]
plt.rcParams['font.size'] = 10

def find_csv_files(log_dir="./logs"):
    """查找CSV监控文件"""
    pattern = os.path.join(log_dir, "system_metrics_*.csv")
    csv_files = glob.glob(pattern)
    return sorted(csv_files)

def load_csv_data(csv_file):
    """加载CSV数据"""
    try:
        df = pd.read_csv(csv_file)
        # 转换时间戳列
        df['Timestamp'] = pd.to_datetime(df['Timestamp'])
        
        # 清理数据中的颜色控制字符（ANSI escape codes）
        for col in df.columns:
            if df[col].dtype == 'object':
                # 移除ANSI颜色代码
                df[col] = df[col].astype(str).str.replace(r'\033\[[0-9;]*m', '', regex=True)
        
        return df
    except Exception as e:
        print(f"Error: Cannot read CSV file {csv_file}: {e}")
        return None

def create_system_monitoring_graphs(df, output_dir="./logs"):
    """创建系统监控图表"""
    if df is None or df.empty:
        print("Error: No valid data")
        return
    
    # 创建图表
    fig, axes = plt.subplots(3, 2, figsize=(16, 12))
    fig.suptitle('Asterisk Server System Monitoring Report', fontsize=16, fontweight='bold')
    
    # 设置时间格式
    time_format = mdates.DateFormatter('%H:%M:%S')
    
    # 1. CPU Usage
    ax1 = axes[0, 0]
    ax1.plot(df['Timestamp'], df['CPU_Percent'], 'r-', linewidth=2, label='CPU Usage')
    ax1.set_title('CPU Usage (%)')
    ax1.set_ylabel('Usage (%)')
    ax1.grid(True, alpha=0.3)
    ax1.xaxis.set_major_formatter(time_format)
    ax1.legend()
    
    # 2. Memory Usage
    ax2 = axes[0, 1]
    ax2.plot(df['Timestamp'], df['Memory_Percent'], 'b-', linewidth=2, label='Memory Usage')
    ax2.set_title('Memory Usage (%)')
    ax2.set_ylabel('Usage (%)')
    ax2.grid(True, alpha=0.3)
    ax2.xaxis.set_major_formatter(time_format)
    ax2.legend()
    
    # 3. System Load
    ax3 = axes[1, 0]
    ax3.plot(df['Timestamp'], df['Load_1min'], 'g-', linewidth=2, label='1min Load')
    ax3.plot(df['Timestamp'], df['Load_5min'], 'orange', linewidth=2, label='5min Load')
    ax3.plot(df['Timestamp'], df['Load_15min'], 'purple', linewidth=2, label='15min Load')
    ax3.set_title('System Load')
    ax3.set_ylabel('Load Value')
    ax3.grid(True, alpha=0.3)
    ax3.xaxis.set_major_formatter(time_format)
    ax3.legend()
    
    # 4. Network Traffic
    ax4 = axes[1, 1]
    ax4.plot(df['Timestamp'], df['Network_RX_MBps'], 'cyan', linewidth=2, label='RX (MB/s)')
    ax4.plot(df['Timestamp'], df['Network_TX_MBps'], 'magenta', linewidth=2, label='TX (MB/s)')
    ax4.set_title('Network Traffic')
    ax4.set_ylabel('Traffic (MB/s)')
    ax4.grid(True, alpha=0.3)
    ax4.xaxis.set_major_formatter(time_format)
    ax4.legend()
    
    # 5. Disk I/O
    ax5 = axes[2, 0]
    ax5.plot(df['Timestamp'], df['Disk_Read_MBps'], 'brown', linewidth=2, label='Read (MB/s)')
    ax5.plot(df['Timestamp'], df['Disk_Write_MBps'], 'darkgreen', linewidth=2, label='Write (MB/s)')
    ax5.set_title('Disk I/O')
    ax5.set_ylabel('I/O Speed (MB/s)')
    ax5.grid(True, alpha=0.3)
    ax5.xaxis.set_major_formatter(time_format)
    ax5.legend()
    
    # 6. Asterisk Processes
    ax6 = axes[2, 1]
    ax6.plot(df['Timestamp'], df['Asterisk_Processes'], 'red', linewidth=2, marker='o', markersize=4, label='Asterisk Processes')
    ax6.set_title('Asterisk Processes')
    ax6.set_ylabel('Process Count')
    ax6.grid(True, alpha=0.3)
    ax6.xaxis.set_major_formatter(time_format)
    ax6.legend()
    
    # 调整布局
    plt.tight_layout()
    
    # 保存图表
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = os.path.join(output_dir, f"system_monitoring_graphs_{timestamp}.png")
    plt.savefig(output_file, dpi=300, bbox_inches='tight')
    print(f"Graphs saved to: {output_file}")
    
    # 显示图表
    plt.show()

def create_summary_graphs(df, output_dir="./logs"):
    """创建汇总图表"""
    if df is None or df.empty:
        print("Error: No valid data")
        return
    
    # 创建汇总图表
    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    fig.suptitle('System Monitoring Summary Report', fontsize=16, fontweight='bold')
    
    # 1. Resource Usage Comparison
    ax1 = axes[0, 0]
    ax1.plot(df['Timestamp'], df['CPU_Percent'], 'r-', linewidth=2, label='CPU')
    ax1.plot(df['Timestamp'], df['Memory_Percent'], 'b-', linewidth=2, label='Memory')
    ax1.set_title('Resource Usage Comparison')
    ax1.set_ylabel('Usage (%)')
    ax1.grid(True, alpha=0.3)
    ax1.legend()
    
    # 2. Network and Disk I/O Comparison
    ax2 = axes[0, 1]
    ax2.plot(df['Timestamp'], df['Network_RX_MBps'], 'cyan', linewidth=2, label='Network RX')
    ax2.plot(df['Timestamp'], df['Network_TX_MBps'], 'magenta', linewidth=2, label='Network TX')
    ax2.plot(df['Timestamp'], df['Disk_Read_MBps'], 'brown', linewidth=2, label='Disk Read')
    ax2.plot(df['Timestamp'], df['Disk_Write_MBps'], 'darkgreen', linewidth=2, label='Disk Write')
    ax2.set_title('I/O Performance Comparison')
    ax2.set_ylabel('Speed (MB/s)')
    ax2.grid(True, alpha=0.3)
    ax2.legend()
    
    # 3. Statistics
    ax3 = axes[1, 0]
    metrics = ['CPU_Percent', 'Memory_Percent', 'Load_1min']
    labels = ['CPU Usage', 'Memory Usage', 'System Load']
    colors = ['red', 'blue', 'green']
    
    for i, (metric, label, color) in enumerate(zip(metrics, labels, colors)):
        mean_val = df[metric].mean()
        max_val = df[metric].max()
        ax3.bar([f'{label}\nMean', f'{label}\nMax'], 
                [mean_val, max_val], 
                color=color, alpha=0.7)
    
    ax3.set_title('Key Metrics Statistics')
    ax3.set_ylabel('Value')
    ax3.grid(True, alpha=0.3)
    
    # 4. Hourly Distribution
    ax4 = axes[1, 1]
    # 创建小时分布
    df['Hour'] = df['Timestamp'].dt.hour
    hourly_cpu = df.groupby('Hour')['CPU_Percent'].mean()
    hourly_memory = df.groupby('Hour')['Memory_Percent'].mean()
    
    hours = list(range(24))
    cpu_values = [hourly_cpu.get(hour, 0) for hour in hours]
    memory_values = [hourly_memory.get(hour, 0) for hour in hours]
    
    ax4.bar([h-0.2 for h in hours], cpu_values, width=0.4, label='CPU', color='red', alpha=0.7)
    ax4.bar([h+0.2 for h in hours], memory_values, width=0.4, label='Memory', color='blue', alpha=0.7)
    ax4.set_title('Resource Usage by Hour')
    ax4.set_xlabel('Hour')
    ax4.set_ylabel('Average Usage (%)')
    ax4.set_xticks(hours)
    ax4.legend()
    ax4.grid(True, alpha=0.3)
    
    # 调整布局
    plt.tight_layout()
    
    # 保存图表
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = os.path.join(output_dir, f"system_monitoring_summary_{timestamp}.png")
    plt.savefig(output_file, dpi=300, bbox_inches='tight')
    print(f"Summary graphs saved to: {output_file}")
    
    # 显示图表
    plt.show()

def print_statistics(df):
    """打印统计信息"""
    if df is None or df.empty:
        print("Error: No valid data")
        return
    
    print("\n=== System Monitoring Statistics ===")
    print(f"Monitoring Duration: {df['Timestamp'].max() - df['Timestamp'].min()}")
    print(f"Data Points: {len(df)}")
    
    print("\n--- CPU Usage ---")
    print(f"Average: {df['CPU_Percent'].mean():.2f}%")
    print(f"Maximum: {df['CPU_Percent'].max():.2f}%")
    print(f"Minimum: {df['CPU_Percent'].min():.2f}%")
    
    print("\n--- Memory Usage ---")
    print(f"Average: {df['Memory_Percent'].mean():.2f}%")
    print(f"Maximum: {df['Memory_Percent'].max():.2f}%")
    print(f"Minimum: {df['Memory_Percent'].min():.2f}%")
    
    print("\n--- System Load ---")
    print(f"1min Load Average: {df['Load_1min'].mean():.2f}")
    print(f"5min Load Average: {df['Load_5min'].mean():.2f}")
    print(f"15min Load Average: {df['Load_15min'].mean():.2f}")
    
    print("\n--- Network Traffic ---")
    print(f"Average RX Speed: {df['Network_RX_MBps'].mean():.2f} MB/s")
    print(f"Average TX Speed: {df['Network_TX_MBps'].mean():.2f} MB/s")
    
    print("\n--- Disk I/O ---")
    print(f"Average Read Speed: {df['Disk_Read_MBps'].mean():.2f} MB/s")
    print(f"Average Write Speed: {df['Disk_Write_MBps'].mean():.2f} MB/s")
    
    print("\n--- Asterisk Processes ---")
    print(f"Average Process Count: {df['Asterisk_Processes'].mean():.1f}")
    print(f"Maximum Process Count: {df['Asterisk_Processes'].max()}")
    print(f"Minimum Process Count: {df['Asterisk_Processes'].min()}")

def main():
    parser = argparse.ArgumentParser(description='Generate system monitoring data graphs')
    parser.add_argument('--csv-file', help='Specify CSV file path')
    parser.add_argument('--log-dir', default='./logs', help='Log directory path')
    parser.add_argument('--output-dir', default='./logs', help='Output directory path')
    parser.add_argument('--summary-only', action='store_true', help='Generate summary graphs only')
    parser.add_argument('--detailed-only', action='store_true', help='Generate detailed graphs only')
    
    args = parser.parse_args()
    
    # 查找CSV文件
    if args.csv_file:
        csv_files = [args.csv_file]
    else:
        csv_files = find_csv_files(args.log_dir)
    
    if not csv_files:
        print(f"Error: No system monitoring CSV files found in {args.log_dir}")
        print("Please run asterisk_server_monitor.sh first to generate monitoring data")
        sys.exit(1)
    
    # 使用最新的CSV文件
    csv_file = csv_files[-1]
    print(f"Using CSV file: {csv_file}")
    
    # 加载数据
    df = load_csv_data(csv_file)
    if df is None:
        sys.exit(1)
    
    # 打印统计信息
    print_statistics(df)
    
    # 生成图表
    if not args.summary_only:
        create_system_monitoring_graphs(df, args.output_dir)
    
    if not args.detailed_only:
        create_summary_graphs(df, args.output_dir)

if __name__ == "__main__":
    main()
