import time, argparse, logging, os, sys
from pyVoIP.VoIP import VoIPPhone
from pyVoIP.VoIP.status import PhoneStatus
from src.utils.config import (LOCAL_IP, ASTERISK_SERVER_IP, ASTERISK_SERVER_PORT, SIP_PORT, RTP_LOW, RTP_HIGH, TIMEOUT, 
                             SIP_PASSWORD)
from src.db.database import get_connection_pool, execute_db_operation
from src.db.db_operations import record_softphone_registration_status


def setup_logging(username):
    """为软电话实例设置独立的日志文件"""
    # 创建 log/softphone 目录
    logs_dir = os.path.join("log", "softphone")
    if not os.path.exists(logs_dir):
        os.makedirs(logs_dir)
    
    # 设置日志文件名
    log_filename = os.path.join(logs_dir, f"softphone_{username}.log")
    
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(message)s',
        handlers=[
            logging.FileHandler(log_filename, mode='w'),
            logging.StreamHandler()  # 同时输出到控制台
        ]
    )
    
    return logging.getLogger(f"softphone_{username}")

# --- Call Handling Function ---
def handle_incoming_call(call, username=None, logger=None):
    """
    Callback function for incoming calls from AMI stress test.
    Automatically answers calls and handles DTMF menu for extension 1004.
    """
    if username is None:
        username = "Unknown"
    if logger is None:
        logger = logging.getLogger("default")
    
    logger.info(f"[{username}] Incoming call received...")
    try:
        call.answer()
        logger.info(f"[{username}] Call answered.")
        time.sleep(TIMEOUT)
        call.hangup()
        logger.info(f"[{username}] Call hung up.")
    except OSError as e:
        if "Address already in use" in str(e):
            logger.error(f"[{username}] 端口冲突错误: {e}")
        else:
            logger.error(f"[{username}] 网络错误: {e}")
    except Exception as e:
        logger.error(f"[{username}] 呼叫处理错误: {e}")


def parse_arguments():
    """解析命令行参数"""
    parser = argparse.ArgumentParser(description='SIP软电话压力测试客户端')
    parser.add_argument('--username', '-u', default='1102', help='SIP用户名 (默认: 1102)')
    parser.add_argument('--password', '-p', default=SIP_PASSWORD, help='SIP密码 (默认: {})'.format(SIP_PASSWORD))
    parser.add_argument('--server', '-s', default=ASTERISK_SERVER_IP, help='Asterisk服务器IP (默认: {})'.format(ASTERISK_SERVER_IP))
    parser.add_argument('--port', '-P', type=int, default=SIP_PORT, help='Asterisk服务器端口 (默认: {})'.format(SIP_PORT))
    parser.add_argument('--sip-port', type=int, default=SIP_PORT, help='本地SIP端口 (默认: {})'.format(SIP_PORT))
    parser.add_argument('--rtp-low', type=int, default=RTP_LOW, help='RTP端口范围起始 (默认: {})'.format(RTP_LOW))
    parser.add_argument('--rtp-high', type=int, default=RTP_HIGH, help='RTP端口范围结束 (默认: {})'.format(RTP_HIGH))
    parser.add_argument('--timeout', '-t', type=int, default=TIMEOUT, help='呼叫超时时间 (默认: {}秒)'.format(TIMEOUT))
    parser.add_argument('--test-mode', action='store_true', help='启用测试模式，记录数据库日志')
    return parser.parse_args()

def run_softphone(username, password=SIP_PASSWORD, server=ASTERISK_SERVER_IP, port=SIP_PORT, timeout=TIMEOUT, 
                 sip_port=None, rtp_low=None, rtp_high=None, logger=None, enable_db_logging=False):
    """运行单个软电话实例的函数"""
    if logger is None:
        logger = logging.getLogger("default")
    
    logger.info(f"[{username}] 检测到本地IP: {LOCAL_IP}")
    logger.info(f"[{username}] 启动SIP端点: {username}")
    logger.info(f"[{username}] 服务器: {server}:{port}")
    
    # 使用提供的端口或默认端口
    if sip_port is None:
        sip_port = SIP_PORT
    if rtp_low is None:
        rtp_low = RTP_LOW
    if rtp_high is None:
        rtp_high = RTP_HIGH
    
    logger.info(f"[{username}] 使用端口: SIP={sip_port}, RTP={rtp_low}-{rtp_high}")

    # 创建带有用户名的回调函数
    def callback_with_username(call):
        handle_incoming_call(call, username, logger)

    phone = None
    registration_status = "FAILED"
    error_message = None
    process_id = os.getpid()
    
    try:
        # 尝试创建软电话实例，如果端口被占用则尝试其他端口
        max_port_attempts = 10
        for attempt in range(max_port_attempts):
            try:
                current_sip_port = sip_port + attempt if attempt > 0 else sip_port
                current_rtp_low = rtp_low + (attempt * 2) if attempt > 0 else rtp_low
                current_rtp_high = rtp_high + (attempt * 2) if attempt > 0 else rtp_high
                
                logger.info(f"[{username}] 尝试端口: SIP={current_sip_port}, RTP={current_rtp_low}-{current_rtp_high}")
                
                phone = VoIPPhone(server, port, username, password, callCallback=callback_with_username,
                    myIP=LOCAL_IP, sipPort=current_sip_port, rtpPortLow=current_rtp_low, rtpPortHigh=current_rtp_high)
                phone.start()
                break
            except OSError as e:
                if "Address already in use" in str(e) and attempt < max_port_attempts - 1:
                    logger.warning(f"[{username}] 端口 {current_sip_port} 被占用，尝试下一个端口...")
                    continue
                else:
                    raise e

        # 尝试注册，最多等待15秒
        start_time = time.time()
        timeout = 15  # 15秒超时
        
        while time.time() - start_time < timeout:
            status = phone.get_status()
            logger.info(f"[{username}] 当前状态: {status}")
            
            if status == PhoneStatus.REGISTERED:
                logger.info(f"[{username}] 已成功注册到Asterisk！")
                registration_status = "SUCCESS"
                # 记录成功注册到数据库（仅在启用时）
                if enable_db_logging:
                    execute_db_operation(
                        record_softphone_registration_status,
                        username, server, port, sip_port, rtp_low, rtp_high,
                        registration_status, None, process_id
                    )
                return phone
            elif status == PhoneStatus.FAILED:
                logger.error(f"[{username}] 注册失败，状态: {status}")
                registration_status = "FAILED"
                error_message = f"注册失败，状态: {status}"
                break
            
            time.sleep(1)  # 每秒检查一次
        
        # 超时或失败
        final_status = phone.get_status()
        logger.error(f"[{username}] 注册失败，最终状态: {final_status}")
        logger.error(f"[{username}] 注册失败")
        
        if registration_status == "FAILED":
            registration_status = "TIMEOUT"
            error_message = f"注册超时，最终状态: {final_status}"
        
        # 记录失败注册到数据库（仅在启用时）
        if enable_db_logging:
            execute_db_operation(
                record_softphone_registration_status,
                username, server, port, sip_port, rtp_low, rtp_high,
                registration_status, error_message, process_id
            )
        
        # 确保停止软电话
        try:
            phone.stop()
            logger.info(f"[{username}] 软电话已停止")
        except Exception as e:
            logger.error(f"[{username}] 停止软电话时发生错误: {e}")
        
        return None

    except Exception as e:
        logger.error(f"[{username}] 发生错误: {e}")
        registration_status = "FAILED"
        error_message = str(e)
        
        # 记录异常到数据库（仅在启用时）
        if enable_db_logging:
            execute_db_operation(
                record_softphone_registration_status,
                username, server, port, sip_port, rtp_low, rtp_high,
                registration_status, error_message, process_id
            )
        return None

def stop_softphone(phone, username, logger=None):
    """停止软电话实例"""
    if logger is None:
        logger = logging.getLogger("default")
    
    if phone:
        current_status = phone.get_status()
        logger.info(f"[{username}] 停止软电话 (当前状态: {current_status})...")
        try:
            phone.stop()
            logger.info(f"[{username}] 软电话已停止")
        except Exception as e:
            logger.error(f"[{username}] 停止软电话时发生错误: {e}")

# --- Main execution ---
if __name__ == "__main__":
    # 解析命令行参数
    args = parse_arguments()
    
    # 设置SIP配置
    SIP_USERNAME = args.username
    SIP_PASSWORD = args.password
    ASTERISK_SERVER_IP = args.server
    ASTERISK_SERVER_PORT = args.port
    TIMEOUT = args.timeout
    
    # 设置端口配置
    SIP_PORT = args.sip_port if args.sip_port else 5060
    RTP_LOW = args.rtp_low if args.rtp_low else 10000
    RTP_HIGH = args.rtp_high if args.rtp_high else 10001
    
    # 设置日志
    logger = setup_logging(SIP_USERNAME)
    
    logger.info(f"Detected Local IP: {LOCAL_IP}")
    logger.info(f"Starting SIP endpoint: {SIP_USERNAME} for testing...")
    logger.info(f"Server: {ASTERISK_SERVER_IP}:{ASTERISK_SERVER_PORT}")
    logger.info(f"Local SIP Port: {SIP_PORT}, RTP Ports: {RTP_LOW}-{RTP_HIGH}")
    logger.info("Press Ctrl+C to stop.")

    phone = None
    # 启用数据库日志记录（仅在直接运行时）
    enable_db_logging = args.test_mode
    port = args.port
    try:
        phone = run_softphone(SIP_USERNAME, SIP_PASSWORD, ASTERISK_SERVER_IP, ASTERISK_SERVER_PORT, TIMEOUT, SIP_PORT, RTP_LOW, RTP_HIGH, logger, enable_db_logging)
        
        if phone and phone.get_status() == PhoneStatus.REGISTERED:
            logger.info(f"[{SIP_USERNAME}] SIP注册成功，软电话正在运行...")
            try:
                while True:
                    time.sleep(1)
            except KeyboardInterrupt:
                logger.info("检测到Ctrl+C，正在优雅退出...")
        else:
            logger.error(f"[{SIP_USERNAME}] SIP注册失败，程序退出")
            print(f"SIP_REGISTRATION_FAILED:{SIP_USERNAME}")  # 输出到stdout供父进程检查
            sys.exit(1)

    except Exception as e:
        logger.error(f"An error occurred: {e}")
    finally:
        stop_softphone(phone, SIP_USERNAME, logger)
        logger.info("Exiting.")