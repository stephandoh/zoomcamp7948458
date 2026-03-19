from datetime import datetime
from kafka import KafkaConsumer
from src.models import Ride, ride_deserializer

# Kafka connection
server = 'localhost:9092'
topic_name = 'rides'

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset='earliest',  # start from the beginning
    group_id='rides-console',      # consumer group ID
    value_deserializer=ride_deserializer
)

print(f"Listening to {topic_name}...")

# Read and print 10 messages for demo
count = 0
for message in consumer:
    ride = message.value
    pickup_dt = datetime.fromtimestamp(ride.tpep_pickup_datetime / 1000)

    print(f"Received: PU={ride.PULocationID}, DO={ride.DOLocationID}, "
          f"distance={ride.trip_distance}, amount=${ride.total_amount:.2f}, "
          f"pickup={pickup_dt}")

    count += 1
    if count >= 10:
        print(f"\n... received {count} messages so far (stopping after 10 for demo)")
        break

consumer.close()


