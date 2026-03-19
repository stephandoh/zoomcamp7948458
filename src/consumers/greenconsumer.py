import json
from kafka import KafkaConsumer

# Kafka connection
server = 'localhost:9092'
topic_name = 'green-trips'

# Consumer with a short timeout so it exits when done
consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset='earliest',  # start from beginning
    group_id='green-console',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    consumer_timeout_ms=5000  # exit if no new messages for 5 seconds
)

print("Reading messages from Kafka...")

count = 0
for message in consumer:
    trip = message.value
    if trip["trip_distance"] > 5.0:
        count += 1

consumer.close()

print(f"Trips > 5 km: {count}")