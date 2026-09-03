#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
日志简化脚本
去除重复的日志条目，忽略时间戳和进程ID的差异
按时间戳分组处理，保持原始格式
"""

import re
import sys
from collections import defaultdict
from typing import List, Dict, Tuple


def extract_timestamp(line: str) -> str:
    """
    提取时间戳部分
    例如: [Sep 16 12:37:18] VERBOSE[133025] manager.c: ...
    返回: [Sep 16 12:37:18]
    """
    match = re.match(r'(\[[^\]]+\])', line)
    return match.group(1) if match else ""


def extract_log_content(line: str) -> str:
    """
    从日志行中提取内容部分，去除时间戳和进程ID
    例如: [Sep 16 12:37:18] VERBOSE[133025] manager.c: Manager 'amiuser' logged on from 192.168.10.244
    返回: VERBOSE manager.c: Manager 'amiuser' logged on from 192.168.10.244
    """
    # 匹配时间戳模式 [Sep 16 12:37:18]
    timestamp_pattern = r'\[[^\]]+\]\s*'
    
    # 匹配进程ID模式 [133025]
    pid_pattern = r'\[[0-9]+\]\s*'
    
    # 去除时间戳
    content = re.sub(timestamp_pattern, '', line)
    
    # 去除进程ID
    content = re.sub(pid_pattern, '', content)
    
    return content.strip()


def is_timestamp_line(line: str) -> bool:
    """
    检查是否是带时间戳的日志行
    """
    return line.startswith('[') and ']' in line


def extract_log_entry(lines: List[str], start_idx: int) -> Tuple[List[str], int]:
    """
    提取一个完整的日志条目（可能包含多行）
    返回: (日志条目行列表, 下一个条目的开始索引)
    """
    entry_lines = []
    idx = start_idx
    
    # 添加第一行（带时间戳的行）
    if idx < len(lines) and is_timestamp_line(lines[idx]):
        entry_lines.append(lines[idx].rstrip('\n'))
        idx += 1
        
        # 继续添加后续行，直到遇到下一个带时间戳的行
        while idx < len(lines):
            line = lines[idx]
            
            # 如果遇到新的时间戳行，停止
            if is_timestamp_line(line):
                break
                
            # 添加当前行（去除换行符）
            entry_lines.append(line.rstrip('\n'))
            idx += 1
    
    return entry_lines, idx


def simplify_log(input_file: str, output_file: str) -> None:
    """
    简化日志文件，去除重复条目
    """
    print(f"正在读取日志文件: {input_file}")
    
    with open(input_file, 'r', encoding='utf-8', errors='ignore') as f:
        lines = f.readlines()
    
    print(f"原始日志行数: {len(lines)}")
    
    # 存储已见过的内容及其出现次数
    seen_content: Dict[str, int] = defaultdict(int)
    simplified_lines: List[str] = []
    
    i = 0
    while i < len(lines):
        line = lines[i].rstrip('\n')
        
        # 跳过空行
        if not line.strip():
            i += 1
            continue
        
        # 如果是带时间戳的行，提取完整日志条目
        if is_timestamp_line(line):
            entry_lines, next_idx = extract_log_entry(lines, i)
            
            # 将多行条目合并为单个字符串进行比较
            entry_content = '\n'.join(entry_lines)
            
            # 提取用于比较的内容（去除时间戳和进程ID）
            content_for_comparison = '\n'.join([extract_log_content(line) for line in entry_lines])
            
            # 检查是否已存在相同内容
            if content_for_comparison in seen_content:
                seen_content[content_for_comparison] += 1
                print(f"发现重复条目 (第{seen_content[content_for_comparison]}次): {content_for_comparison[:50]}...")
            else:
                seen_content[content_for_comparison] = 1
                # 保留原始格式的完整条目
                simplified_lines.extend(entry_lines)
            
            i = next_idx
        else:
            # 非时间戳行，直接添加
            simplified_lines.append(line)
            i += 1
    
    # 写入简化后的日志
    print(f"正在写入简化后的日志: {output_file}")
    with open(output_file, 'w', encoding='utf-8') as f:
        for line in simplified_lines:
            f.write(line + '\n')
    
    print(f"简化完成!")
    print(f"原始行数: {len(lines)}")
    print(f"简化后行数: {len(simplified_lines)}")
    print(f"减少行数: {len(lines) - len(simplified_lines)}")
    print(f"压缩率: {((len(lines) - len(simplified_lines)) / len(lines) * 100):.1f}%")


def main():
    """
    主函数
    """
    if len(sys.argv) != 3:
        print("用法: python simplify_log.py <输入文件> <输出文件>")
        print("示例: python simplify_log.py full.log simplified.log")
        sys.exit(1)
    
    input_file = sys.argv[1]
    output_file = sys.argv[2]
    
    try:
        simplify_log(input_file, output_file)
    except FileNotFoundError:
        print(f"错误: 找不到文件 {input_file}")
        sys.exit(1)
    except Exception as e:
        print(f"错误: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
