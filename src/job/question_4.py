from pyflink.table import EnvironmentSettings, TableEnvironment

def run_job():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("parallelism.default", "1")

    # 1. 定义 Source (Kafka/Redpanda)
    source_ddl = """
        CREATE TABLE green_trips (
            PULocationID INT,
            lpep_pickup_datetime STRING,
            event_timestamp AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'green-trips',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'properties.group.id' = 'question-4-group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """
    t_env.execute_sql(source_ddl)

    # 2. 定义 Sink (Postgres)
    sink_ddl = """
        CREATE TABLE trips_by_location (
            window_start TIMESTAMP(3),
            PULocationID INT,
            num_trips BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = 'trips_by_location',
            'username' = 'postgres',
            'password' = 'postgres'
        )
    """
    t_env.execute_sql(sink_ddl)

    # 3. 窗口聚合逻辑：按 5 分钟窗口统计
    t_env.get_config().set("table.exec.sink.upsert-materialize", "NONE")
    
    aggregation_query = """
        INSERT INTO trips_by_location
        SELECT 
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) AS window_start,
            PULocationID,
            COUNT(*) AS num_trips
        FROM green_trips
        GROUP BY 
            PULocationID, 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE)
    """
    t_env.execute_sql(aggregation_query)

if __name__ == '__main__':
    run_job()