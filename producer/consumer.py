from kafka import KafkaConsumer
import json

# 1. Connect to Kafka and subscribe to the topic
consumer = KafkaConsumer(
    'crypto-trades',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest'  # Read messages from the very beginning if no committed offset exists
)

print("Waiting for messages from Kafka... 👀")

# 2. Loop to continuously read messages
for msg in consumer:
    print(f"Received: {msg.value}")