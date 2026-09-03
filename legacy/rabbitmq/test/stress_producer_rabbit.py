import threading
import pika
import time
import random
import logging

# Suppress pika debug logs
logging.getLogger("pika").setLevel(logging.WARNING)

NUM_PRODUCERS = 1000        # Simulate 1000 clients
MESSAGES_PER_PRODUCER = 10  # Each sends 10 messages
QUEUE_NAME = 'stress_test'

def producer_task(producer_id):
    # Each thread creates its own connection
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=False)

    for i in range(MESSAGES_PER_PRODUCER):
        msg = f"Producer-{producer_id} says hello #{i+1}"
        channel.basic_publish(
            exchange='',
            routing_key=QUEUE_NAME,
            body=msg,
            properties=pika.BasicProperties(delivery_mode=1)  # non-persistent
        )
        # Optional: small random delay to avoid thundering herd
        time.sleep(random.uniform(0.001, 0.01))
    
    connection.close()
    print(f"Producer {producer_id} finished.")

if __name__ == "__main__":
    start_time = time.time()
    threads = []

    print(f"Starting {NUM_PRODUCERS} producer threads...")
    for i in range(NUM_PRODUCERS):
        t = threading.Thread(target=producer_task, args=(i+1,))
        threads.append(t)
        t.start()

    # Wait for all to finish
    for t in threads:
        t.join()

    elapsed = time.time() - start_time
    total_msgs = NUM_PRODUCERS * MESSAGES_PER_PRODUCER
    print(f"\n✅ Sent {total_msgs} messages in {elapsed:.2f} seconds")
    print(f"📈 Throughput: {total_msgs / elapsed:.1f} msg/sec")