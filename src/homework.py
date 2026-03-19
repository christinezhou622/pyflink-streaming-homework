import os
from pyflink.table import EnvironmentSettings, TableEnvironment

# 1. 创建 Flink 表环境
env_settings = EnvironmentSettings.in_streaming_mode()
t_env = TableEnvironment.create(env_settings)

# 2. 定义从 Kafka (Redpanda) 读取数据的 SQL 语句
# 注意：连接地址是 localhost:9092
source_query = """
    CREATE TABLE green_taxi_data (
        PULocationID INT,
        DOLocationID INT,
        trip_distance DOUBLE,
        total_amount DOUBLE,
        tpep_pickup_datetime BIGINT  -- 因为你在模型里转成了毫秒整数
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'rides',
        'properties.bootstrap.servers' = 'redpanda:29092',
        'properties.group.id' = 'test-group',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json'
    )
"""

t_env.execute_sql(source_query)

# 3. 简单的查询：查看数据是否流入
print("正在等待 Flink 接收数据...")
result_table = t_env.sql_query("SELECT * FROM green_taxi_data")
result_table.execute().print()