import pandas as pd
from kafka import KafkaProducer
import json
from time import time

# 1. 设置连接和 Topic
TOPIC_NAME = 'green-trips'
KAFKA_SERVER = 'localhost:9092'

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 2. 读取指定字段
columns = [
    'lpep_pickup_datetime', 'lpep_dropoff_datetime', 'PULocationID', 
    'DOLocationID', 'passenger_count', 'trip_distance', 
    'tip_amount', 'total_amount'
]

print("正在读取数据文件...")
df = pd.read_parquet('green_tripdata_2025-10.parquet', columns=columns)

# 3. 核心计时环节
t0 = time()

print(f"开始发送数据到 {TOPIC_NAME}...")
for _, row in df.iterrows():
    message = row.to_dict()
    # 转换时间戳为字符串
    message['lpep_pickup_datetime'] = str(message['lpep_pickup_datetime'])
    message['lpep_dropoff_datetime'] = str(message['lpep_dropoff_datetime'])
    
    producer.send(TOPIC_NAME, value=message)

producer.flush()
t1 = time()

# 4. 输出结果
print(f'took {(t1 - t0):.2f} seconds')