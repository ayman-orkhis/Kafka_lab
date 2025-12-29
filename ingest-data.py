import time    # Used to add delay between API calls
import requests   # Used to send HTTP GET requests to the API
from kafka import KafkaProducer   # Used to publish messages to Kafka
import json        # Used to serialize Python objects into JSON

#Configuration
BROKER = "localhost:9092"
TOPIC_NAME = "velib-stations"
API_KEY = "c8dfc19fabbb9032e344a142350ca88d35ba3501"
API_URL = f"https://api.jcdecaux.com/vls/v1/stations?contract=toulouse&apiKey={API_KEY}"

#Initialisation of the Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"Starting data ingestion to topic '{TOPIC_NAME}' every 10 seconds...")

#Loop to fetch data from the API and send to Kafka
while True:
    try:
        # Call the JCDecaux API
        response = requests.get(API_URL)
        #Verify successful response
        if response.status_code == 200:
            stations = response.json()
            for station in stations:
                #send each station record to Kafka
                producer.send(TOPIC_NAME, station)
            print(f"Sent {len(stations)} station records to Kafka topic '{TOPIC_NAME}'")
        else:
            print(f"API error: {response.status_code} -> {response.text}")
    except Exception as e:
        print(f"Error: {e}")
    time.sleep(10)


