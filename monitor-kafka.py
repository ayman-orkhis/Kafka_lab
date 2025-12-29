import time
from kafka import KafkaConsumer

# Configuration
BROKER = "localhost:9092"
# Kafka monitor
def monitor_kafka():
    print("Simple Kafka monitor running...\n")

    while True:
        try:
            # Create a temporary consumer only to get the list of topics
            temp_consumer = KafkaConsumer(bootstrap_servers=[BROKER])
            topics = temp_consumer.topics() # Get list of topics
            temp_consumer.close() # Close temporary consumer

            print("Detected topics:", topics)
            # For each topic, get partition and offset info
            for topic in topics:
                # Create a consumer for the topic
                consumer = KafkaConsumer(
                    topic,
                    bootstrap_servers=[BROKER],
                    auto_offset_reset="latest",
                    enable_auto_commit=False,
                    consumer_timeout_ms=500
                )

                # Try to read the last message (if exists)
                message = None
                # Read messages to get the last one
                for msg in consumer:
                    message = msg
                # Print topic info
                if message:
                    print(f"{topic}, Partition {message.partition}, Offset {message.offset}, Timestamp {message.timestamp}")
                else:
                    print(f"{topic}, No messages yet.")
                # Close the consumer for the topic
                consumer.close()

            print("-" * 60)
            time.sleep(2)
        # CTRL + C exit
        except KeyboardInterrupt:
            print("Stopped.")
            break

        except Exception as e:
            print("Error:", e)
            time.sleep(2)

if __name__ == "__main__":
    monitor_kafka()
