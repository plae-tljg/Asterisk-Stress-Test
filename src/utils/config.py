#!/usr/bin/env python3

"""
FastAGI服务器配置模块
集中管理所有配置项
"""

import os
import socket
from datetime import datetime

VENV_PATH = "/home/fit/Videos/phone_stress_test/test_phone_stress_env/bin/python"

# =========================
# 数据库配置
# =========================
DB_CONFIG = {
    "dbname": "asterisk_server_lkm",
    "user": "postgres",
    "password": "password",
    "host": "192.168.10.244",
    "port": "5432",
    "maxconn": 2400,
    "minconn": 20,
}

# =========================
# 音频配置
# =========================
AUDIO_CONFIG = {
    "sounds_directory": "/var/lib/asterisk/sounds",
    "supported_formats": [".wav", ".gsm", ".ulaw", ".alaw", ".mp3"],
    "default_digits": "1234567890#*",
}

# =========================
# 日志配置
# =========================
LOG_DIR = os.path.join(os.getcwd(), "log")
if not os.path.exists(LOG_DIR):
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
    except Exception:
        LOG_DIR = os.getcwd()
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)

def _get_log_filename():
    """生成带时间戳的日志文件名"""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return f"fastagi_concurrent_{timestamp}.log"

LOGGING_CONFIG = {
    "log_directory": LOG_DIR,
    "log_file": _get_log_filename(),
    "log_level": "DEBUG",
    "log_format": "%(asctime)s - %(levelname)s - %(message)s",
}

IMPROVED_LOGGING_CONFIG = {
    "log_directory": LOG_DIR,
    "log_level": "DEBUG",
    "log_format": "%(asctime)s - %(levelname)s - [%(name)s] - %(message)s",
    "enable_individual_logging": True,  # 启用个体日志
    "enable_session_logging": True,     # 启用会话日志
    "individual_log_format": "%(asctime)s - %(levelname)s - [%(name)s] - %(message)s",
    "session_log_format": "%(asctime)s - %(levelname)s - [%(name)s] - %(message)s",
}

# =========================
# AGI配置
# =========================
AGI_CONFIG = {
    "max_audio_files": 3,
    "delay_between_audio": 1,  # 秒
    "timeout_digits": 5000,    # 毫秒
    "enable_verbose": False,   # 控制是否向Asterisk控制台输出verbose信息
}

# =========================
# 配置获取函数
# =========================
def get_db_config():
    """获取数据库配置。"""
    return DB_CONFIG.copy()

def get_audio_config():
    """获取音频配置。"""
    return AUDIO_CONFIG.copy()

def get_logging_config():
    """获取日志配置。"""
    return LOGGING_CONFIG.copy()

def get_improved_logging_config():
    """获取改进的日志配置。"""
    return IMPROVED_LOGGING_CONFIG.copy()

def get_agi_config():
    """获取AGI配置。"""
    return AGI_CONFIG.copy()

def get_local_ip():
    """获取本地IP地址，优先使用非回环地址"""
    try:
        # 创建一个UDP socket连接到外部地址来获取本地IP
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        return local_ip
    except Exception:
        # 如果上面的方法失败，回退到原来的方法
        return socket.gethostbyname(socket.gethostname())

LOCAL_IP = get_local_ip()

# =========================
# 软电话及呼叫相关配置
# =========================
ASTERISK_SERVER_IP = "192.168.10.181"   # get_local_ip()
ASTERISK_AMI_SERVER_PORT = 5038
AMI_USERNAME = "amiuser"
AMI_PASSWORD = "password"
SIP_PASSWORD = "password"
SIP_PORT = 5060
RTP_LOW = 10000
RTP_HIGH = 10001
TIMEOUT = 30

CALLER_ID_BASE = "Stress Test Caller"
CONTEXT = "from-internal"
CALL_DURATION_TIMEOUT = 30000  # 呼叫尝试超时时间（毫秒）

# 固定端点配置 - 用于压力测试
FIXED_ENDPOINT = 1102

# 并发呼叫默认配置
DEFAULT_NUM_CONCURRENT_CALLS = 120
DEFAULT_CALL_TO_EXT = "1101"
DEFAULT_MAX_WORKERS = 120
DEFAULT_MAX_RETRIES = 5  # 最大重试次数
DEFAULT_RETRY_DELAY = 1.5  # 重试间隔（秒）
DEFAULT_CALL_TIMEOUT = 30000  # 呼叫超时时间（毫秒）

NUM_SOCKET_LISTEN = 2400
MAX_WORKERS_AGI = 2400
