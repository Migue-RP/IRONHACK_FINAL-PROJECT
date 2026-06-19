import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

# Configure the Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = 'sensor_data'

def generate_sensor_data():
    """Generates a mix of normal data and rare anomalies."""
    sensor_id = random.choice(["sensor_01", "sensor_02", "sensor_03"])
    
    # Normal temperature range: 20-25
    # Anomaly: Occasionally inject values outside this range
    if random.random() < 0.15:  # 5% chance of anomaly
        temp = random.uniform(40.0, 50.0)
    else:
        temp = random.uniform(20.0, 25.0)
        
    return {
        "sensor_id": sensor_id,
        "temperature": temp,
        "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    }

print(f"Starting producer on topic '{TOPIC}'. Press Ctrl+C to stop.")

try:
    while True:
        data = generate_sensor_data()
        producer.send(TOPIC, value=data)
        print(f"Sent: {data}")
        time.sleep(1)  # Send one record per second
except KeyboardInterrupt:
    print("Stopping producer...")
finally:
    producer.close()