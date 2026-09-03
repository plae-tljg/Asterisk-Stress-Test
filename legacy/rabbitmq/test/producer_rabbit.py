import pika
import random
import time

people = ["Alice", "Bob", "Charlie", "Dana"]
phrases = ["Hello!", "How are you?", "Nice weather!", "See you later!"]

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# Declare a queue (idempotent)
channel.queue_declare(queue='conversation')

print("Producer: Sending messages... Press Ctrl+C to stop.")
try:
    while True:
        speaker = random.choice(people)
        msg = random.choice(phrases)
        message = f"{speaker}: {msg}"
        channel.basic_publish(exchange='', routing_key='conversation', body=message)
        print(f"Sent: {message}")
        time.sleep(1)  # simulate delay
except KeyboardInterrupt:
    print("\nStopping producer.")
finally:
    connection.close()