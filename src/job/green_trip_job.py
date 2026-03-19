import os
from pyflink.table import EnvironmentSettings, TableEnvironment

def run_job():
    # 1. 创建环境并强制设置并行度为 1
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("parallelism.default", "1")

    # 2. 定义 Source (Redpanda)
    # 注意：使用 redpanda:29092
    source_ddl = """
        CREATE TABLE green_trips (
            PULocationID INT,
            lpep_pickup_datetime STRING,
            trip_distance DOUBLE,
            total_amount DOUBLE
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'green-trips',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'properties.group.id' = 'flink-consumer-group',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """

    # 3. 添加时间列和 Watermark
    # 使用计算列将字符串转为 TIMESTAMP
    t_env.execute_sql(source_ddl)
    
    table_with_watermark = """
        CREATE VIEW green_trips_watermarked AS
        SELECT 
            *,
            TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss') AS event_timestamp
        FROM green_trips
    """
    t_env.execute_sql(table_with_watermark)
    
    # 定义带 Watermark 的最终表 (或者在 DDL 直接定义)
    # 这里为了清晰，直接在下一个查询中使用 TUMBLE 窗口
    
    # 4. 定义 Sink (Postgres)
    sink_ddl = """
        CREATE TABLE processed_trips (
            PULocationID INT,
            trip_count BIGINT,
            avg_fare_amount DOUBLE,
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3)
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = 'processed_trips',
            'username' = 'postgres',
            'password' = 'postgres'
        )
    """
    t_env.execute_sql(sink_ddl)

    # 5. 执行聚合逻辑 (示例：按 5 分钟窗口统计)
    # 具体的 Question 4 逻辑通常在这里
    query = """
        INSERT INTO processed_trips
        SELECT 
            PULocationID,
            COUNT(*) as trip_count,
            AVG(total_amount) as avg_fare_amount,
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end
        FROM (
            SELECT PULocationID, total_amount, 
            TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss') as event_timestamp
            FROM green_trips
        )
        GROUP BY 
            PULocationID, 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE)
    """
    t_env.execute_sql(query)

if __name__ == '__main__':
    run_job()