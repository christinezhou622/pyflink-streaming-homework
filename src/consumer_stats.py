from kafka import KafkaConsumer
import json

# 1. 初始化 Consumer
# 注意：使用 'earliest' 确保从头开始读取
consumer = KafkaConsumer(
    'green-trips',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='distance-counter-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    # 设置超时时间，如果 5 秒没收到新消息就自动退出循环
    consumer_timeout_ms=5000 
)

count = 0
print("正在读取数据并统计 trip_distance > 5.0 的订单...")

try:
    for message in consumer:
        trip = message.value
        # 获取距离并进行比较
        if trip.get('trip_distance', 0) > 5.0:
            count += 1
except Exception as e:
    print(f"统计出错: {e}")

print(f"统计完成！")
print(f"trip_distance > 5 的订单数量为: {count}")