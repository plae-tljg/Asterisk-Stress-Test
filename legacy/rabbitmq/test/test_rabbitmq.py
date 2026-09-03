#!/usr/bin/env python3

"""
RabbitMQ连接测试脚本
用于测试RabbitMQ连接和消息发送
"""

import pika
import json
import sys
from datetime import datetime

# RabbitMQ配置
RABBITMQ_HOST = 'localhost'
RABBITMQ_PORT = 5672
RABBITMQ_USER = 'guest'
RABBITMQ_PASSWORD = 'guest'
RABBITMQ_VHOST = '/'
RABBITMQ_QUEUE = 'fastagi_db_operations'

def test_rabbitmq_connection():
    """测试RabbitMQ连接"""
    print("=" * 50)
    print("测试RabbitMQ连接...")
    print("=" * 50)
    
    try:
        print(f"连接到RabbitMQ: {RABBITMQ_HOST}:{RABBITMQ_PORT}")
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
        parameters = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            virtual_host=RABBITMQ_VHOST,
            credentials=credentials
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        
        print("✅ RabbitMQ连接成功!")
        
        # 声明队列
        print(f"声明队列: {RABBITMQ_QUEUE}")
        channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
        print("✅ 队列声明成功!")
        
        # 发送测试消息
        test_message = {
            'id': 'test-001',
            'timestamp': datetime.now().isoformat(),
            'type': 'test',
            'data': {
                'message': 'Hello RabbitMQ!',
                'test': True
            }
        }
        
        print("发送测试消息...")
        channel.basic_publish(
            exchange='',
            routing_key=RABBITMQ_QUEUE,
            body=json.dumps(test_message, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=2,  # 使消息持久化
            )
        )
        print("✅ 测试消息发送成功!")
        
        # 检查队列状态
        method = channel.queue_declare(queue=RABBITMQ_QUEUE, passive=True)
        message_count = method.method.message_count
        print(f"队列中的消息数量: {message_count}")
        
        connection.close()
        print("✅ 连接已关闭")
        
        return True
        
    except Exception as e:
        print(f"❌ RabbitMQ连接失败: {e}")
        print("\n可能的解决方案:")
        print("1. 检查RabbitMQ服务是否运行: sudo systemctl status rabbitmq-server")
        print("2. 启动RabbitMQ服务: sudo systemctl start rabbitmq-server")
        print("3. 检查防火墙设置")
        print("4. 检查RabbitMQ配置")
        return False

def test_message_consumption():
    """测试消息消费"""
    print("\n" + "=" * 50)
    print("测试消息消费...")
    print("=" * 50)
    
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
        parameters = pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            virtual_host=RABBITMQ_VHOST,
            credentials=credentials
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        
        # 声明队列
        channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)
        
        # 设置QoS
        channel.basic_qos(prefetch_count=1)
        
        print("开始消费消息...")
        print("等待5秒...")
        
        def callback(ch, method, properties, body):
            print(f"收到消息: {body.decode('utf-8')}")
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print("消息已确认")
        
        channel.basic_consume(
            queue=RABBITMQ_QUEUE,
            on_message_callback=callback
        )
        
        # 消费一条消息后停止
        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            channel.stop_consuming()
        
        connection.close()
        print("✅ 消息消费测试完成")
        
    except Exception as e:
        print(f"❌ 消息消费测试失败: {e}")

if __name__ == '__main__':
    print("RabbitMQ连接和消息测试")
    print("=" * 50)
    
    # 测试连接
    if test_rabbitmq_connection():
        # 测试消息消费
        test_message_consumption()
    else:
        print("\n❌ 无法连接到RabbitMQ，请先解决连接问题")
        sys.exit(1)
