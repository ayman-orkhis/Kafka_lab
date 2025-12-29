import json
from kafka import KafkaConsumer, KafkaProducer

# Configuration
BROKER = "localhost:9092"
INPUT_TOPIC = "stations-status"
OUTPUT_TOPIC = "empty-stations"

# Consumer reading station status updates
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Producer sending empty/non-empty station events
producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Dictionary to track empty state of stations
station_empty_state = {}

print(f"Listening to '{INPUT_TOPIC}' and tracking empty/non-empty station changes...")
# Loop to process incoming station status messages
for message in consumer:
    station = message.value # Get station data from message
    station_number = station.get("number")
    available_bikes = station.get("available_bikes", 0)

    if station_number is None:
        continue
    # Check previous empty state
    was_empty = station_empty_state.get(station_number, False)
    is_empty = available_bikes == 0

    # Station became empty
    if not was_empty and is_empty:
        producer.send(OUTPUT_TOPIC, {
            "event": "became_empty",
            "station": station
        })
        print(f"🚨 Station {station_number} became EMPTY.")
        station_empty_state[station_number] = True

    # Station is no longer empty
    elif was_empty and not is_empty:
        producer.send(OUTPUT_TOPIC, {
            "event": "no_longer_empty",
            "station": station
        })
        print(f"✅ Station {station_number} is NO LONGER empty.")
        station_empty_state[station_number] = False
