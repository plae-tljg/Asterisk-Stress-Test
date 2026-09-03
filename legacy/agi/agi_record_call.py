#!/usr/bin/env python3

import sys, io, os, re, psycopg2, logging, datetime
from psycopg2 import Error

# --- Logging Configuration ---
def setup_logging():
    """Setup logging to both file and console"""
    # 使用当前用户可写的目录
    log_dir = "/tmp"
    log_file = os.path.join(log_dir, "record_call_agi.log")
    
    # Configure logging
    logging.basicConfig(
        level=logging.DEBUG,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file, mode='a'),
            logging.StreamHandler(sys.stderr)  # Also log to stderr for Asterisk
        ]
    )
    return logging.getLogger(__name__)

logger = setup_logging()

# 测试日志是否工作
logger.info("=== 脚本启动 ===")
logger.info(f"Python版本: {sys.version}")
logger.info(f"当前用户: {os.getuid() if hasattr(os, 'getuid') else 'unknown'}")
logger.info(f"当前工作目录: {os.getcwd()}")

# --- PostgreSQL Database Configuration ---
# IMPORTANT: Replace with your actual database credentials
DB_CONFIG = {
    'dbname': 'asterisk_server_lkm',
    'user': 'postgres',
    'password': 'password',
    'host': '192.168.10.244', # Or your PostgreSQL server IP/hostname
    'port': '5432'
}

# --- AGI Communication Functions ---
def agi_read_env():
    """Reads AGI environment variables from stdin."""
    logger.info("开始读取AGI环境变量")
    env = {}
    
    # 检查是否在真实的AGI环境中
    import select
    import time
    
    try:
        # 等待最多1秒看是否有输入
        ready, _, _ = select.select([sys.stdin], [], [], 1.0)
        if not ready:
            # 没有输入，可能不在AGI环境中
            logger.warning("未检测到AGI环境变量输入，脚本可能不在Asterisk AGI环境中运行")
            print("警告：未检测到AGI环境变量输入，脚本可能不在Asterisk AGI环境中运行")
            print("请使用 --test 参数进行测试模式")
            return {}
    except (OSError, io.UnsupportedOperation) as e:
        # 在测试模式下，StringIO不支持fileno，直接返回空字典
        logger.warning(f"select操作失败: {e}")
        return {}
    
    logger.info("开始从stdin读取AGI变量")
    line_count = 0
    while True:
        try:
            line = sys.stdin.readline()
            if line is None:
                logger.warning("stdin.readline()返回None")
                break
            line = line.strip()
            line_count += 1
            logger.debug(f"第{line_count}行: '{line}'")
            
            if line == '':  # Blank line indicates end of AGI variables
                logger.info("AGI变量读取完成")
                break
            
            # AGI variables are in the format 'key: value'
            if ':' in line:
                key, value = line.split(':', 1)
                key = key.strip()
                value = value.strip()
                if key.startswith('agi_'):
                    env[key] = value
                    logger.debug(f"设置AGI变量: {key} = {value}")
        except Exception as e:
            logger.error(f"读取AGI变量时出错: {e}")
            break
    
    logger.info(f"总共读取到 {len(env)} 个AGI环境变量")
    logger.info(f"AGI变量列表: {list(env.keys())}")
    return env

def agi_send_command(command):
    """Sends a command to Asterisk via stdout and reads its response."""
    logger.debug(f"发送AGI命令: {command}")
    sys.stdout.write(command + '\n')
    sys.stdout.flush() # Crucial for AGI communication [14]
    
    # 检查是否在真实的AGI环境中
    import select
    try:
        ready, _, _ = select.select([sys.stdin], [], [], 0.1)  # 等待0.1秒
        if ready:
            response = sys.stdin.readline().strip()
            logger.debug(f"收到AGI响应: {response}")
            return response
        else:
            # 不在AGI环境中，返回模拟响应
            logger.debug("未收到AGI响应，返回模拟响应")
            return "200 result=0"
    except (OSError, io.UnsupportedOperation) as e:
        # 在测试模式下，StringIO不支持fileno，直接返回模拟响应
        logger.debug(f"select操作失败: {e}，返回模拟响应")
        return "200 result=0"

def agi_verbose(message, level=3):
    """Sends a verbose message to the Asterisk CLI."""
    agi_send_command(f'VERBOSE "{message}" {level}')

def main():
    logger.info("=== AGI脚本开始执行 ===")
    logger.info(f"脚本参数: {sys.argv}")
    logger.info(f"当前工作目录: {os.getcwd()}")
    
    agi_verbose("Python AGI script 'record_call.py' started.", 3)

    # 1. Read AGI environment variables
    agi_env = agi_read_env()
    
    # 如果没有AGI环境变量，退出
    if not agi_env:
        logger.error("无法读取AGI环境变量，脚本退出")
        print("错误：无法读取AGI环境变量，脚本退出")
        return

    # Extract relevant AGI variables
    channel = agi_env.get('agi_channel', 'N/A')
    unique_id = agi_env.get('agi_uniqueid', 'N/A')
    callerid_num = agi_env.get('agi_callerid', 'N/A')
    callerid_name = agi_env.get('agi_calleridname', 'N/A')
    context = agi_env.get('agi_context', 'N/A')
    extension = agi_env.get('agi_extension', 'N/A')
    priority = agi_env.get('agi_priority', 'N/A')
    request = agi_env.get('agi_request', 'N/A')

    logger.info(f"提取的AGI变量: channel={channel}, unique_id={unique_id}, callerid={callerid_num}")

    # Parse AGI arguments if any were passed from the dialplan
    # Arguments are passed as sys.argv after the script name
    # e.g., AGI(record_call.py,arg1,arg2)
    agi_args = "N/A"
    if len(sys.argv) > 1:
        agi_args = ','.join(sys.argv[1:])
        logger.info(f"AGI参数: {agi_args}")
    
    # 在真实AGI环境中，参数也可能通过request字段传递
    # 格式通常是: agi://localhost/record_call.py?arg1=value1&arg2=value2
    if request != 'N/A' and '?' in request:
        # 提取URL参数
        url_parts = request.split('?', 1)
        if len(url_parts) > 1:
            query_params = url_parts[1]
            if agi_args == "N/A":
                agi_args = query_params
            else:
                agi_args += "&" + query_params
            logger.info(f"从request中提取的参数: {query_params}")
    
    agi_verbose(f"AGI_CHANNEL: {channel}", 3)
    agi_verbose(f"AGI_UNIQUEID: {unique_id}", 3)
    agi_verbose(f"AGI_CALLERID: {callerid_num} ({callerid_name})", 3)
    agi_verbose(f"AGI_CONTEXT: {context}, EXTENSION: {extension}, PRIORITY: {priority}", 3)
    agi_verbose(f"AGI_REQUEST: {request}", 3)
    agi_verbose(f"AGI_ARGS: {agi_args}", 3)

    logger.info("开始连接数据库")
    conn = None
    insertion_status = 'failed'
    try:
        # 2. Connect to PostgreSQL
        logger.info(f"尝试连接到数据库: {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        conn = psycopg2.connect(**DB_CONFIG) # [2, 3, 5, 6, 7, 8]
        logger.info("数据库连接成功")
        cur = conn.cursor()

        # 3. Prepare and execute the INSERT statement
        insert_sql = """
            INSERT INTO asterisk_call_records (
                agi_channel, agi_uniqueid, agi_callerid_num, agi_callerid_name,
                agi_context, agi_extension, agi_priority, agi_request, agi_args
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """
        data = (
            channel, unique_id, callerid_num, callerid_name,
            context, extension, priority, request, agi_args
        )
        
        logger.info(f"执行SQL插入: {insert_sql}")
        logger.info(f"插入数据: {data}")
        cur.execute(insert_sql, data) # Use parameterized query to prevent SQL injection [4, 6, 8, 10, 11]
        conn.commit() # Commit the transaction [8, 10]
        insertion_status = 'success'
        logger.info("数据库插入成功")
        agi_verbose("Call record successfully inserted into PostgreSQL.", 3)

    except (Exception, Error) as e: # Catch specific psycopg2 errors or general exceptions [10]
        logger.error(f"数据库错误: {e}")
        agi_verbose(f"Database error: {e}", 1) # Level 1 for critical errors
        if conn:
            conn.rollback() # Rollback in case of error
        insertion_status = f'failed: {e}'
    finally:
        if conn:
            cur.close()
            conn.close()
            logger.info("数据库连接已关闭")
            agi_verbose("PostgreSQL connection closed.", 3)
    
    # Optionally, set an Asterisk channel variable to indicate success/failure
    logger.info(f"设置Asterisk变量 RECORD_DB_STATUS = {insertion_status}")
    agi_send_command(f'SET VARIABLE RECORD_DB_STATUS "{insertion_status}"')
    agi_verbose("Python AGI script finished.", 3)
    logger.info("=== AGI脚本执行完成 ===")

if __name__ == '__main__':
    logger.info("=== 开始参数解析 ===")
    
    try:
        import argparse
        
        # 创建命令行参数解析器
        parser = argparse.ArgumentParser(description='AGI脚本用于记录通话到PostgreSQL数据库')
        parser.add_argument('--test', action='store_true', help='启用测试模式，模拟AGI环境变量')
        parser.add_argument('--channel', default='SIP/1001-00000001', help='测试模式下的通道名称')
        parser.add_argument('--callerid', default='1001', help='测试模式下的主叫号码')
        parser.add_argument('--callerid-name', default='Test User', help='测试模式下的主叫名称')
        parser.add_argument('--context', default='from-internal', help='测试模式下的上下文')
        parser.add_argument('--extension', default='1002', help='测试模式下的分机号')
        parser.add_argument('--args', default='', help='测试模式下的AGI参数')
        
        logger.info(f"解析参数: {sys.argv}")
        
        # 检查是否有--开头的参数（命令行测试参数）
        has_test_args = any(arg.startswith('--') for arg in sys.argv[1:])
        
        if has_test_args:
            # 有测试参数，使用argparse解析
            args = parser.parse_args()
            logger.info("参数解析完成")
            
            # 检查是否在真实的AGI环境中
            # 在AGI环境中，sys.argv[0]是脚本名，sys.argv[1:]是AGI参数（不包含--开头的参数）
            # 在命令行测试中，会有--test等参数
            is_real_agi = False  # 有--参数说明是测试模式
        else:
            # 没有--参数，说明是AGI环境，跳过argparse
            logger.info("检测到AGI环境，跳过argparse解析")
            args = None
            is_real_agi = True
        
        logger.info(f"脚本参数: {sys.argv}")
        logger.info(f"是否真实AGI环境: {is_real_agi}")
        logger.info(f"测试模式参数: {args.test if args else 'N/A'}")
        
        if not is_real_agi and args and args.test:
            logger.info("进入测试模式")
            # 测试模式：直接模拟AGI环境变量并执行数据库插入
            print("运行测试模式...")
            
            # 模拟AGI环境变量
            test_env = {
                'agi_channel': args.channel,
                'agi_uniqueid': '1234567890.123',
                'agi_callerid': args.callerid,
                'agi_calleridname': args.callerid_name,
                'agi_context': args.context,
                'agi_extension': args.extension,
                'agi_priority': '1',
                'agi_request': 'record_call.py'
            }
            
            # 提取相关变量
            channel = test_env.get('agi_channel', 'N/A')
            unique_id = test_env.get('agi_uniqueid', 'N/A')
            callerid_num = test_env.get('agi_callerid', 'N/A')
            callerid_name = test_env.get('agi_calleridname', 'N/A')
            context = test_env.get('agi_context', 'N/A')
            extension = test_env.get('agi_extension', 'N/A')
            priority = test_env.get('agi_priority', 'N/A')
            request = test_env.get('agi_request', 'N/A')
            
            # 处理测试参数
            agi_args = args.args if args.args else "N/A"
            
            print(f"测试数据: 通道={channel}, 主叫={callerid_num}, 上下文={context}, 分机={extension}")
            
            # 直接执行数据库插入
            conn = None
            insertion_status = 'failed'
            try:
                # 连接数据库
                conn = psycopg2.connect(**DB_CONFIG)
                cur = conn.cursor()
                
                # 准备并执行INSERT语句
                insert_sql = """
                    INSERT INTO asterisk_call_records (
                        agi_channel, agi_uniqueid, agi_callerid_num, agi_callerid_name,
                        agi_context, agi_extension, agi_priority, agi_request, agi_args
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """
                data = (
                    channel, unique_id, callerid_num, callerid_name,
                    context, extension, priority, request, agi_args
                )
                
                cur.execute(insert_sql, data)
                conn.commit()
                insertion_status = 'success'
                print("测试模式：通话记录成功插入到PostgreSQL数据库")
                
            except (Exception, Error) as e:
                print(f"测试模式数据库错误: {e}")
                if conn:
                    conn.rollback()
                insertion_status = f'failed: {e}'
            finally:
                if conn:
                    cur.close()
                    conn.close()
                    print("测试模式：PostgreSQL连接已关闭")
            
            print(f"测试模式执行完成，插入状态: {insertion_status}")
        else:
            logger.info("进入正常AGI模式")
            # 正常AGI模式
            main()
            
    except Exception as e:
        logger.error(f"参数解析或执行过程中出错: {e}")
        import traceback
        logger.error(f"错误堆栈: {traceback.format_exc()}")
        # 如果出错，尝试直接运行main函数
        try:
            logger.info("尝试直接运行main函数")
            main()
        except Exception as e2:
            logger.error(f"main函数也出错: {e2}")