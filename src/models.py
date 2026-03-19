import json
from dataclasses import dataclass, asdict

@dataclass
class Ride:
    PULocationID: int
    DOLocationID: int
    trip_distance: float
    total_amount: float
    tpep_pickup_datetime: int  # epoch milliseconds

def ride_from_row(row):
    return Ride(
        PULocationID=int(row['PULocationID']),
        DOLocationID=int(row['DOLocationID']),
        trip_distance=float(row['trip_distance']),
        total_amount=float(row['total_amount']),
        tpep_pickup_datetime=int(row['tpep_pickup_datetime'].timestamp() * 1000),
    )

def ride_serializer(ride):
    return json.dumps(asdict(ride)).encode('utf-8')

def ride_deserializer(data):
    ride_dict = json.loads(data.decode('utf-8'))
    return Ride(**ride_dict)