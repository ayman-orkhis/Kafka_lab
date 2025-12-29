import json
from kafka import KafkaConsumer

# Configuration
BROKER = "localhost:9092"
INPUT_TOPIC = "velib-stations"
ARCHIVE_FILE = "velib_data_archive.txt"

# Consumer to read station updates
consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(f"Archiving messages from topic '{INPUT_TOPIC}' to file '{ARCHIVE_FILE}'...")

# Loop to process incoming station data and archive to file
with open(ARCHIVE_FILE, "a", encoding="utf-8") as file:
    for message in consumer:
        data = message.value
        json_line = json.dumps(data, ensure_ascii=False)
        file.write(json_line + "\n")
        print(f"Archived station: {data.get('name', 'unknown')} (ID: {data.get('number')})")
