#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Asterisk extensions.conf 生成器
为100个端点生成完整的配置
"""

def generate_endpoint_config(extension):
    """生成单个端点的完整配置"""
    config = f"""[{extension}]
type=endpoint
context=from-internal
disallow=all
allow=ulaw,alaw
transport=transport-udp
auth={extension}
aors={extension}
rtp_symmetric=yes
direct_media=no
force_rport=yes
rewrite_contact=yes

[{extension}]
type=auth
auth_type=userpass
username={extension}
password=password

[{extension}]
type=aor
max_contacts=1

"""
    return config

def main():
    """主函数：生成100个端点的配置"""
    # 配置参数
    start_extension = 1101
    num_endpoints = 1300
    output_file = "sip_extensions.conf"
    
    print(f"正在生成 {num_endpoints} 个端点的配置...")
    print(f"起始号码: {start_extension}")
    print(f"输出文件: {output_file}")
    
    # 生成配置内容
    with open(output_file, "w", encoding="utf-8") as f:
        # 写入文件头注释
        f.write("; Asterisk extensions.conf - 自动生成\n")
        f.write(f"; 生成时间: {__import__('datetime').datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"; 端点数量: {num_endpoints}\n")
        f.write(f"; 起始号码: {start_extension}\n\n")
        
        # 生成每个端点的配置
        for i in range(num_endpoints):
            extension = start_extension + i
            config = generate_endpoint_config(extension)
            f.write(config)
            
            # 在端点之间添加分隔线（除了最后一个）
            if i < num_endpoints - 1:
                f.write(";" + "="*50 + "\n\n")
    
    print(f"✅ 成功生成 {num_endpoints} 个端点的配置到 {output_file}")
    print(f"📱 端点范围: {start_extension} - {start_extension + num_endpoints - 1}")

if __name__ == "__main__":
    main()
