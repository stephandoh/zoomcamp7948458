import json
import time
import pandas as pd
from kafka import KafkaProducer

# URL of the dataset
url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"

columns = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "tip_amount",
    "total_amount"
]

def main():
    print("Downloading dataset...")
    df = pd.read_parquet(url, columns=columns)
    print("Loaded rows:", len(df))

    # Convert datetime columns to strings for JSON serialization
    df["lpep_pickup_datetime"] = df["lpep_pickup_datetime"].astype(str)
    df["lpep_dropoff_datetime"] = df["lpep_dropoff_datetime"].astype(str)

    # Create Kafka producer with idempotence enabled
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        enable_idempotence=True  # ensures retries won't duplicate messages
    )

    topic_name = "green-trips"

    print("Sending data to Kafka...")
    t0 = time.time()

    for _, row in df.iterrows():
        # Create a simple unique key for each ride
        key = f"{row.PULocationID}-{row.lpep_pickup_datetime}-{row.DOLocationID}"
        producer.send(topic_name, key=key, value=row.to_dict())

    producer.flush()
    t1 = time.time()
    print(f"Took {(t1 - t0):.2f} seconds")

if __name__ == "__main__":
    main()