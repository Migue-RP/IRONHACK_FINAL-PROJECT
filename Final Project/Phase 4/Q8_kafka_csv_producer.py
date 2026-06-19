from kafka import KafkaProducer
import json, csv

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    acks='all' # Ensures at-least-once delivery
)

try:
    with open('C:/Users/migue/Desktop/IRONHACK/week8/Final Project/Phase 4/Q2 input folder/daily_sales.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            producer.send('q8_topic', value=row)
    producer.flush()

except Exception as e:
    print(f"Error: {e}")