import pika

def callback(ch, method, properties, body):
    print(f"Consumer received: {body.decode()}")

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='conversation')

channel.basic_consume(
    queue='conversation',
    on_message_callback=callback,
    auto_ack=True  # auto acknowledge
)

print("Consumer: Waiting for messages... Press Ctrl+C to stop.")
try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("\nStopping consumer.")
    channel.stop_consuming()
    connection.close()