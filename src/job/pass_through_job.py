# src/job/pass_through_job.py

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

# ---- CONFIG ----
# Choose your Kafka offset mode: 'latest-offset' or 'earliest-offset'
KAFKA_OFFSET_MODE = 'latest-offset'  # change to 'earliest-offset' if needed
AUTO_OFFSET_RESET = 'latest'         # change to 'earliest' for backfill

# ---- SOURCE: Kafka ----
def create_events_source_kafka(t_env):
    table_name = "events"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            PULocationID INTEGER,
            DOLocationID INTEGER,
            trip_distance DOUBLE,
            total_amount DOUBLE,
            tpep_pickup_datetime BIGINT
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'topic' = 'rides',
            'scan.startup.mode' = '{KAFKA_OFFSET_MODE}',
            'properties.auto.offset.reset' = '{AUTO_OFFSET_RESET}',
            'format' = 'json'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name

# ---- SINK: PostgreSQL ----
def create_processed_events_sink_postgres(t_env):
    table_name = 'processed_events'
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            PULocationID INTEGER,
            DOLocationID INTEGER,
            trip_distance DOUBLE,
            total_amount DOUBLE,
            pickup_datetime TIMESTAMP
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = '{table_name}',
            'username' = 'postgres',
            'password' = 'postgres',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name

# ---- MAIN PROCESS ----
def log_processing():
    # Streaming environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)  # checkpoint every 10 seconds

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    # Create source and sink tables
    source_table = create_events_source_kafka(t_env)
    postgres_sink = create_processed_events_sink_postgres(t_env)

    # Pipeline: read from Kafka, insert into Postgres
    t_env.execute_sql(
        f"""
        INSERT INTO {postgres_sink}
        SELECT
            PULocationID,
            DOLocationID,
            trip_distance,
            total_amount,
            TO_TIMESTAMP_LTZ(tpep_pickup_datetime, 3) AS pickup_datetime
        FROM {source_table}
        """
    ).wait()

# ---- ENTRY POINT ----
if __name__ == '__main__':
    log_processing()