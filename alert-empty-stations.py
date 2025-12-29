import json
from kafka import KafkaConsumer

# Configuration
BROKER = "localhost:9092"
INPUT_TOPIC = "empty-stations"

# Consumer reading empty station events
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(f"Listening to topic '{INPUT_TOPIC}' for empty station alerts...")

# Loop to process incoming empty station events
for message in consumer:
    data = message.value
    event = data.get("event")
    station = data.get("station", {})

    # We only care about "became_empty" events for alerts
    if event == "became_empty":
        address = station.get("address", "Unknown address")
        city = station.get("contract_name", "Unknown city") # assuming contract_name represents the city
        station_number = station.get("number", "N/A") # Get station number
        # Print alert message
        print("⚠️  ALERT: A station just became EMPTY!")
        print(f"   => Station number: {station_number}")
        print(f"   => Address: {address}")
        print(f"   => City: {city}")
        print("-" * 50)
