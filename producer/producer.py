import json
import time
import random
from kafka import KafkaProducer

# 1. Connect to Kafka via the exposed host listener
producer = KafkaProducer(
    bootstrap_servers='localhost:29092',
    value_serializer=lambda v: v if isinstance(v, (bytes, bytearray)) else json.dumps(v).encode('utf-8')
)

print("Starting data transmission... 🚀")

# 2. Loop to send 20 messages (to keep the test short)
for i in range(20):
    # 3. Data payload to send
    message = {
        "trade_id": i,
        "symbol": "BTCUSDT",
        "price": round(random.uniform(60000, 65000), 2),
        "timestamp": time.time()
    }
    
    # 4. Send message to Kafka
    producer.send('crypto-trades', message)
    print(f"Sent: {message}")
   
    if i % 5 == 0:
        producer.send('crypto-trades', b'this is not valid json')
        print(f"Sent INVALID message for DLQ test")

    # 5. Wait 1 second before sending the next message
    time.sleep(1)

# 6. Ensure all buffered messages are sent
producer.flush()
print("Transmission completed successfully! ✅")