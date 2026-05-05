from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

categories = ["food", "shopping", "travel", "health"]

while True:
    data = {
        "user_id": random.randint(1, 10),
        "amount": random.randint(100, 1000),
        "category": random.choice(categories),
        "timestamp": int(time.time())
    }

    producer.send("transactions", value=data)
    print("Sent:", data)

    time.sleep(1)