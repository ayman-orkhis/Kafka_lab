import json
import time
from kafka import KafkaConsumer, KafkaProducer

# Configuration
BROKER = "localhost:9092"
INPUT_TOPIC = "velib-stations"
OUTPUT_TOPIC = "stations-status"

# Consumer to read station updates
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Producer to send station activity updates
producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Dictionnary to track previous status of stations
previous_status = {}

print(f"Listening to topic '{INPUT_TOPIC}' and tracking station activity...")
# Loop to process incoming station data
for message in consumer:
    station = message.value # Get station data from message
    station_number = station.get("number")
    available_bikes = station.get("available_bikes")
    available_stands = station.get("available_bike_stands") 

    # Skip if station number is missing
    if station_number is None:
        continue

    # if status has changed, send update to OUTPUT_TOPIC
    prev = previous_status.get(station_number)
    if (
        prev is None
        or prev["available_bikes"] != available_bikes
        or prev["available_bike_stands"] != available_stands
    ):
        # Status has changed, send update
        producer.send(OUTPUT_TOPIC, station)
        previous_status[station_number] = {
            "available_bikes": available_bikes,
            "available_bike_stands": available_stands
        }
        print(f"Station {station_number} changed -> sent to '{OUTPUT_TOPIC}'")

    time.sleep(0.01)
