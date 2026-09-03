#!/bin/bash
# Asterisk服务器系统监控脚本
# 在Asterisk服务器上运行此脚本来监控系统资源

# 配置
LOG_DIR="./logs"
INTERVAL=0.5  # 监控间隔（秒）
DURATION=3600  # 监控持续时间（秒），默认1小时
MAX_LOG_FILES=10  # 最大保留日志文件数

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# 创建日志目录
mkdir -p "$LOG_DIR" 2>/dev/null || {
    echo -e "${RED}错误: 无法创建日志目录 $LOG_DIR${NC}"
    exit 1
}

# 清理旧日志文件
cleanup_old_logs() {
    if [ -d "$LOG_DIR" ]; then
        # 使用子shell来执行cd命令，这样它不会影响主脚本的当前工作目录
        # This subshell ensures that the 'cd' command only affects the subshell's environment,
        # not the main script's current working directory.
        (
            cd "$LOG_DIR" || { echo -e "${RED}错误: 无法进入日志目录 $LOG_DIR 进行清理.${NC}" >&2; return 1; }
            # 删除超过最大数量的旧日志文件
            ls -t *.log 2>/dev/null | tail -n +$((MAX_LOG_FILES + 1)) | xargs -r rm -f
            ls -t *.csv 2>/dev/null | tail -n +$((MAX_LOG_FILES + 1)) | xargs -r rm -f
        )
    fi
}

# 检查系统命令
check_commands() {
    local missing_commands=()
    
    # 添加 'ip' 到检查列表，因为它用于网络接口检测
    for cmd in top free uptime awk bc ip; do
        if ! command -v "$cmd" &> /dev/null; then
            missing_commands+=("$cmd")
        fi
    done
    
    if [ ${#missing_commands[@]} -gt 0 ]; then
        echo -e "${RED}错误: 缺少必要的系统命令: ${missing_commands[*]}${NC}"
        exit 1
    fi
}

# 获取网络接口名称
get_network_interface() {
    # 尝试获取主要网络接口
    local interface
    # 检查 'ip' 命令是否存在
    if command -v ip &> /dev/null; then
        interface=$(ip route | grep default | awk '{print $5}' | head -1)
    fi
    
    if [ -z "$interface" ]; then
        # 备用方法：查找第一个非lo接口
        interface=$(ls /sys/class/net/ | grep -v lo | head -1)
    fi
    
    echo "$interface"
}

# 日志文件名
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")
LOG_FILE="$LOG_DIR/system_monitor_$TIMESTAMP.log"
CSV_FILE="$LOG_DIR/system_metrics_$TIMESTAMP.csv"
NETWORK_INTERFACE=$(get_network_interface)

# 创建日志文件 (touch is not strictly necessary if tee -a is used, but harmless)
touch "$LOG_FILE"

echo -e "${GREEN}=== Asterisk服务器系统监控 ===${NC}" | tee -a "$LOG_FILE"
echo "开始时间: $(date)" | tee -a "$LOG_FILE"
echo "监控间隔: ${INTERVAL}秒" | tee -a "$LOG_FILE"
echo "监控时长: ${DURATION}秒" | tee -a "$LOG_FILE"
echo "日志文件: $LOG_FILE" | tee -a "$LOG_FILE"
echo "CSV文件: $CSV_FILE" | tee -a "$LOG_FILE"
echo "网络接口: $NETWORK_INTERFACE" | tee -a "$LOG_FILE"
echo "================================" | tee -a "$LOG_FILE"

# 检查系统命令
check_commands

# 清理旧日志
cleanup_old_logs

# 创建CSV文件头
# 确保CSV文件被正确创建。
echo "Timestamp,CPU_Percent,Memory_Percent,Load_1min,Load_5min,Load_15min,Network_RX_MBps,Network_TX_MBps,Disk_Read_MBps,Disk_Write_MBps,Asterisk_Processes,Network_Interface" > "$CSV_FILE"

# 初始化网络和磁盘计数器
LAST_NET_RX=0
LAST_NET_TX=0
LAST_DISK_READ_SECTORS=0 # 修正变量名
LAST_DISK_WRITE_SECTORS=0 # 修正变量名
LAST_TIME=$(date +%s)

# 信号处理
cleanup() {
    echo -e "\n${YELLOW}收到中断信号，正在停止监控...${NC}"
    # 确保写入正确的日志文件路径
    if [ -f "$LOG_FILE" ]; then
        echo -e "\n${YELLOW}收到中断信号，正在停止监控...${NC}" >> "$LOG_FILE"
    fi
    exit 0
}

trap cleanup SIGINT SIGTERM

# 监控循环
START_TIME=$(date +%s)
while true; do
    CURRENT_TIME=$(date +%s)
    ELAPSED=$((CURRENT_TIME - START_TIME))
    
    # 检查是否超过监控时长
    if [ "$ELAPSED" -ge "$DURATION" ]; then # 引用变量
        echo -e "${GREEN}监控时长已达到 ${DURATION} 秒，停止监控${NC}" | tee -a "$LOG_FILE"
        break
    fi
    
    # 获取当前时间戳
    TIMESTAMP=$(date '+%Y-%m-%d %H:%M:%S')
    
    # CPU使用率
    CPU_PERCENT=$(top -bn1 | grep "Cpu(s)" | awk '{print $2}' | cut -d'%' -f1)
    
    # 内存使用率
    MEMORY_PERCENT=$(free | grep Mem | awk '{printf "%.1f", $3/$2 * 100.0}')
    
    # 系统负载
    LOAD_1MIN=$(uptime | awk -F'load average:' '{print $2}' | awk '{print $1}' | tr -d ',')
    LOAD_5MIN=$(uptime | awk -F'load average:' '{print $2}' | awk '{print $2}' | tr -d ',')
    LOAD_15MIN=$(uptime | awk -F'load average:' '{print $2}' | awk '{print $3}' | tr -d ',')
    
    # 网络使用率
    if [ -n "$NETWORK_INTERFACE" ]; then
        # 确保接口存在于 /proc/net/dev 中
        if grep -q "$NETWORK_INTERFACE:" /proc/net/dev; then # 注意接口名后的冒号
            NET_RX=$(awk -v iface="$NETWORK_INTERFACE" '$1 == iface":" {print $2}' /proc/net/dev)
            NET_TX=$(awk -v iface="$NETWORK_INTERFACE" '$1 == iface":" {print $10}' /proc/net/dev)
        else
            echo -e "${YELLOW}警告: 无法找到网络接口 '$NETWORK_INTERFACE' 的统计信息。网络数据将为0.${NC}" | tee -a "$LOG_FILE"
            NET_RX=0
            NET_TX=0
        fi
    else
        echo -e "${YELLOW}警告: 未检测到网络接口。网络数据将为0.${NC}" | tee -a "$LOG_FILE"
        NET_RX=0
        NET_TX=0
    fi
    
    # 计算网络速度
    if [ "${LAST_NET_RX:-0}" -gt 0 ] && [ "${NET_RX:-0}" -gt 0 ] && [ "$INTERVAL" -gt 0 ]; then
        NET_RX_SPEED=$(echo "scale=2; ($NET_RX - $LAST_NET_RX) / 1024 / 1024 / $INTERVAL" | bc -l 2>/dev/null || echo "0")
        NET_TX_SPEED=$(echo "scale=2; ($NET_TX - $LAST_NET_TX) / 1024 / 1024 / $INTERVAL" | bc -l 2>/dev/null || echo "0")
    else
        NET_RX_SPEED=0
        NET_TX_SPEED=0
    fi
    
    # 磁盘使用率
    # 字段6是已读扇区数，字段10是已写扇区数。每个扇区512字节。
    DISK_READ_SECTORS=$(awk '{sum+=$6} END {print sum+0}' /proc/diskstats 2>/dev/null)
    DISK_WRITE_SECTORS=$(awk '{sum+=$10} END {print sum+0}' /proc/diskstats 2>/dev/null)

    # 处理 diskstats 可能为空或不可读的情况
    DISK_READ_SECTORS=${DISK_READ_SECTORS:-0}
    DISK_WRITE_SECTORS=${DISK_WRITE_SECTORS:-0}

    # 计算磁盘速度
    if [ "${LAST_DISK_READ_SECTORS:-0}" -gt 0 ] && [ "${DISK_READ_SECTORS:-0}" -gt 0 ] && [ "$INTERVAL" -gt 0 ]; then
        DISK_READ_SPEED=$(echo "scale=2; ($DISK_READ_SECTORS - $LAST_DISK_READ_SECTORS) * 512 / 1024 / 1024 / $INTERVAL" | bc -l 2>/dev/null || echo "0")
        DISK_WRITE_SPEED=$(echo "scale=2; ($DISK_WRITE_SECTORS - $LAST_DISK_WRITE_SECTORS) * 512 / 1024 / 1024 / $INTERVAL" | bc -l 2>/dev/null || echo "0")
    else
        DISK_READ_SPEED=0
        DISK_WRITE_SPEED=0
    fi
    
    # Asterisk进程数
    ASTERISK_PROCESSES=$(pgrep -c asterisk 2>/dev/null || echo "0")
    
    # 颜色输出
    if (( $(echo "$CPU_PERCENT > 80" | bc -l) )); then
        CPU_COLOR=$RED
    elif (( $(echo "$CPU_PERCENT > 60" | bc -l) )); then
        CPU_COLOR=$YELLOW
    else
        CPU_COLOR=$GREEN
    fi
    
    if (( $(echo "$MEMORY_PERCENT > 80" | bc -l) )); then
        MEM_COLOR=$RED
    elif (( $(echo "$MEMORY_PERCENT > 60" | bc -l) )); then
        MEM_COLOR=$YELLOW
    else
        MEM_COLOR=$GREEN
    fi
    
    # 记录到日志文件 (line 184 in your original script)
    echo -e "[$TIMESTAMP] ${CPU_COLOR}CPU: ${CPU_PERCENT}%${NC} | ${MEM_COLOR}内存: ${MEMORY_PERCENT}%${NC} | 负载: ${LOAD_1MIN} | 网络RX: ${NET_RX_SPEED}MB/s | 网络TX: ${NET_TX_SPEED}MB/s | 磁盘读: ${DISK_READ_SPEED}MB/s | 磁盘写: ${DISK_WRITE_SPEED}MB/s | Asterisk进程: ${ASTERISK_PROCESSES}" | tee -a "$LOG_FILE"
    
    # 记录到CSV文件 (line 187 in your original script)
    echo "$TIMESTAMP,$CPU_PERCENT,$MEMORY_PERCENT,$LOAD_1MIN,$LOAD_5MIN,$LOAD_15MIN,$NET_RX_SPEED,$NET_TX_SPEED,$DISK_READ_SPEED,$DISK_WRITE_SPEED,$ASTERISK_PROCESSES,$NETWORK_INTERFACE" >> "$CSV_FILE"
    
    # 更新计数器
    LAST_NET_RX=$NET_RX
    LAST_NET_TX=$NET_TX
    LAST_DISK_READ_SECTORS=$DISK_READ_SECTORS # 使用修正后的变量名
    LAST_DISK_WRITE_SECTORS=$DISK_WRITE_SECTORS # 使用修正后的变量名
    LAST_TIME=$CURRENT_TIME
    
    # 等待指定间隔
    sleep "$INTERVAL" # 引用变量
done

# 生成简单报告
echo -e "\n${BLUE}=== 监控报告 ===${NC}" | tee -a "$LOG_FILE"
echo "结束时间: $(date)" | tee -a "$LOG_FILE"
# 减去CSV文件头行
MONITOR_DATAPOINTS=$(wc -l < "$CSV_FILE")
if [ "$MONITOR_DATAPOINTS" -gt 0 ]; then
    MONITOR_DATAPOINTS=$((MONITOR_DATAPOINTS - 1))
fi
echo "监控数据点: $MONITOR_DATAPOINTS" | tee -a "$LOG_FILE"

# 计算平均值（如果有数据的话）
if [ -s "$CSV_FILE" ] && [ $(wc -l < "$CSV_FILE") -gt 1 ]; then
    echo -e "${BLUE}=== 统计信息 ===${NC}" | tee -a "$LOG_FILE"
    
    # 计算CPU平均值
    CPU_AVG=$(tail -n +2 "$CSV_FILE" | awk -F',' '{sum+=$2} END {if (NR > 0) printf "%.2f", sum/NR else print "N/A"}')
    echo "平均CPU使用率: ${CPU_AVG}%" | tee -a "$LOG_FILE"
    
    # 计算内存平均值
    MEM_AVG=$(tail -n +2 "$CSV_FILE" | awk -F',' '{sum+=$3} END {if (NR > 0) printf "%.2f", sum/NR else print "N/A"}')
    echo "平均内存使用率: ${MEM_AVG}%" | tee -a "$LOG_FILE"
    
    # 计算负载平均值
    LOAD_AVG=$(tail -n +2 "$CSV_FILE" | awk -F',' '{sum+=$4} END {if (NR > 0) printf "%.2f", sum/NR else print "N/A"}')
    echo "平均系统负载: ${LOAD_AVG}" | tee -a "$LOG_FILE"
    
    # 找出峰值
    MAX_CPU=$(tail -n +2 "$CSV_FILE" | awk -F',' '{if($2>max) max=$2} END {print max}')
    MAX_MEM=$(tail -n +2 "$CSV_FILE" | awk -F',' '{if($3>max) max=$3} END {print max}')
    MAX_LOAD=$(tail -n +2 "$CSV_FILE" | awk -F',' '{if($4>max) max=$4} END {print max}')
    
    echo "峰值CPU使用率: ${MAX_CPU}%" | tee -a "$LOG_FILE"
    echo "峰值内存使用率: ${MAX_MEM}%" | tee -a "$LOG_FILE"
    echo "峰值系统负载: ${MAX_LOAD}" | tee -a "$LOG_FILE"
else
    echo -e "${YELLOW}没有足够的监控数据来生成统计信息。${NC}" | tee -a "$LOG_FILE"
fi

echo -e "${GREEN}监控完成！${NC}" | tee -a "$LOG_FILE"