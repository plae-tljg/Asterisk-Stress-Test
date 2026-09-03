import pika
import time

def callback(ch, method, properties, body):
    print(f"Consumer received: {body.decode()}")

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='stress_test')

channel.basic_consume(
    queue='stress_test',
    on_message_callback=callback,
    auto_ack=True  # auto acknowledge
)

print("Stress Consumer: Waiting for messages... Press Ctrl+C to stop.")
try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping stress consumer.")
    channel.stop_consuming()
    connection.close()
