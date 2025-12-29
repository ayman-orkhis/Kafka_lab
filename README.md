# Vélib Bike Sharing System - Real-time Data Streaming Application

## Project Overview

This project implements a real-time data streaming application that monitors bike-sharing stations (Vélib, Vélô, etc.) across multiple cities using the JCDecaux API. The application tracks station availability, detects when stations become empty or have bikes returned, and provides real-time monitoring through an Apache Kafka messaging pipeline.

**Lab Subject**: Real-time Data Stream Management using Apache Kafka and Python

## System Architecture

The application consists of six interconnected Python scripts that form a data pipeline:

```
API (JCDecaux) 
    ↓
ingest-data.py → [velib-stations topic]
    ↓
stations-activity.py → [stations-status topic]
    ↓
empty-stations.py → [empty-stations topic]
    ↓
alert-empty-stations.py (console alerts)

Parallel processes:
archive-data.py → archives [velib-stations topic] to file
monitor-kafka.py → displays real-time Kafka topic status
```

## Prerequisites

### System Requirements
- **Apache Kafka** (version 2.x or higher) running locally on `localhost:9092`
- **Zookeeper** running on `localhost:2181` (bundled with Kafka)
- **Python 3.6+**

### API Requirements
- Valid JCDecaux API Key from: https://developer.jcdecaux.com/#/signup
- Internet connection to access the JCDecaux API

### Python Dependencies
```bash
pip install kafka-python requests
```

## Installation & Setup

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```
Or manually:
```bash
pip install kafka-python requests
```

### 2. Start Kafka
Ensure Kafka is running on your system:
```bash
# Start Zookeeper
./bin/zookeeper-server-start.sh config/zookeeper.properties

# In another terminal, start Kafka Broker
./bin/kafka-server-start.sh config/server.properties
```

### 3. Create Kafka Topics
Execute these commands in the Kafka `bin/` directory:
```bash
# Create required topics
./bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic velib-stations
./bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic stations-status
./bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic empty-stations

# Verify topics were created
./bin/kafka-topics.sh --list --zookeeper localhost:2181
```

### 4. Configure API Key
Update the API key in `ingest-data.py`:
```python
API_KEY = "your_actual_api_key_here"  # Replace with your JCDecaux API key
```

## Script Descriptions

### 1. `ingest-data.py` - Data Ingestion
**Purpose**: Fetches real-time bike station data from the JCDecaux API and publishes to Kafka

**Functionality**:
- Queries the JCDecaux API for Toulouse station data every 10 seconds
- Sends each station record as a JSON message to the `velib-stations` topic
- Handles API errors and network failures gracefully

**Output**: 
```
Starting data ingestion to topic 'velib-stations' every 10 seconds...
Sent 74 station records to Kafka topic 'velib-stations'
```

**Run**:
```bash
python ingest-data.py
```

---

### 2. `stations-activity.py` - Activity Detector
**Purpose**: Monitors station status changes and publishes updates

**Functionality**:
- Listens to the `velib-stations` topic for incoming station data
- Tracks the previous state of each station (available bikes and free slots)
- Detects changes in station status
- Publishes updated station data to the `stations-status` topic only when changes occur

**Output**:
```
Listening to topic 'velib-stations' and tracking station activity...
Station 4007 changed -> sent to 'stations-status'
Station 4008 changed -> sent to 'stations-status'
```

**Run**:
```bash
python stations-activity.py
```

---

### 3. `empty-stations.py` - Empty Station Detector
**Purpose**: Tracks empty/non-empty state transitions

**Functionality**:
- Listens to the `stations-status` topic for station updates
- Maintains a state dictionary tracking which stations are empty
- Detects transitions:
  - **Became empty**: Available bikes changed from > 0 to 0
  - **No longer empty**: Available bikes changed from 0 to > 0
- Publishes events to the `empty-stations` topic with full station details

**Output**:
```
Listening to 'stations-status' and tracking empty/non-empty station changes...
🚨 Station 4023 became EMPTY.
✅ Station 4023 is NO LONGER empty.
```

**Run**:
```bash
python empty-stations.py
```

---

### 4. `alert-empty-stations.py` - Real-time Alerts
**Purpose**: Displays user-friendly alerts when stations become empty

**Functionality**:
- Listens to the `empty-stations` topic
- Filters for "became_empty" events only
- Displays console alerts with:
  - Station number
  - Station address
  - City (contract name)

**Output**:
```
Listening to topic 'empty-stations' for empty station alerts...
⚠️  ALERT: A station just became EMPTY!
   => Station number: 4023
   => Address: 46 rue Boulbonne
   => City: Toulouse
--------------------------------------------------
```

**Run**:
```bash
python alert-empty-stations.py
```

---

### 5. `archive-data.py` - Data Archival
**Purpose**: Persists all incoming station data to a file

**Functionality**:
- Listens to the `velib-stations` topic
- Archives each station record as JSON lines in a file
- Useful for later analysis or replay

**Output File**: `velib_data_archive.txt`
```
{"address": "46 rue Boulbonne", ..., "number": 4023, ...}
{"address": "5 avenue du Général Eisenhower", ..., "number": 4024, ...}
```

**Run**:
```bash
python archive-data.py
```

---

### 6. `monitor-kafka.py` - Kafka Monitoring
**Purpose**: Real-time monitoring of all Kafka topics

**Functionality**:
- Displays all active Kafka topics every 2 seconds
- Shows partition, offset, and timestamp information
- Useful for debugging and monitoring pipeline health
- Supports graceful shutdown with CTRL+C

**Output**:
```
Simple Kafka monitor running...

Detected topics: dict_keys(['velib-stations', 'stations-status', 'empty-stations'])
velib-stations, Partition 0, Offset 1234, Timestamp 1672329600000
stations-status, Partition 0, Offset 567, Timestamp 1672329599000
empty-stations, Partition 0, Offset 89, Timestamp 1672329598000
------------------------------------------------------------
```

**Run**:
```bash
python monitor-kafka.py
```

---

## Execution Workflow

### Recommended Execution Order (in separate terminals)

1. **Terminal 1**: Start Kafka services
   ```bash
   # Ensure Kafka and Zookeeper are running
   ```

2. **Terminal 2**: Start the data ingestion pipeline
   ```bash
   python ingest-data.py
   ```

3. **Terminal 3**: Start the activity detector
   ```bash
   python stations-activity.py
   ```

4. **Terminal 4**: Start the empty station detector
   ```bash
   python empty-stations.py
   ```

5. **Terminal 5**: Start monitoring and alerts
   ```bash
   python alert-empty-stations.py
   python archive-data.py  # Optional, can run in same or separate terminal
   python monitor-kafka.py  # Optional, for Kafka health monitoring
   ```

**Note**: All scripts run indefinitely. Use CTRL+C to stop any script.

## Data Flow Example

```
1. API returns: {"number": 4023, "available_bikes": 5, "available_bike_stands": 3, ...}
   ↓
2. ingest-data.py sends to velib-stations

3. stations-activity.py detects change, sends to stations-status

4. empty-stations.py tracks state:
   - If available_bikes: 1 → 0: sends "became_empty" event
   - If available_bikes: 0 → 1: sends "no_longer_empty" event

5. alert-empty-stations.py listens for "became_empty" and prints alert

6. archive-data.py stores all records to velib_data_archive.txt

7. monitor-kafka.py displays topic health metrics
```

## Output Files

- **`velib_data_archive.txt`**: JSON-lined archive of all station data ingested from the API

## Key Features

✅ **Real-time Processing**: Data flows through Kafka topics with minimal latency  
✅ **State Tracking**: Maintains station state across multiple events  
✅ **Event-Driven**: Detects and reacts to specific state transitions  
✅ **Fault-Tolerant**: Graceful error handling and automatic reconnection  
✅ **Scalable**: Kafka enables horizontal scaling of consumers  
✅ **Monitoring**: Built-in Kafka health checks and data archival  

## Notes

- The application focuses on **Toulouse** city data (contract_name: "toulouse")
- API calls are made every **10 seconds** to avoid rate limiting
- Kafka topics use **1 partition** and **1 replication factor** (suitable for development)
- All timestamps are in Unix epoch milliseconds
- Archive file grows indefinitely; manually manage or truncate for long-running instances

## Lab Requirements Fulfillment

✓ Script 1: `ingest-data.py` - API ingestion with regular intervals  
✓ Script 2: `stations-activity.py` - Status change detection  
✓ Script 3: `empty-stations.py` - Empty/non-empty state transitions  
✓ Script 4: `alert-empty-stations.py` - Console alerts with station details  
✓ Script 5: `archive-data.py` - File-based data archival  
✓ Script 6: `monitor-kafka.py` - Real-time Kafka monitoring  

## References

- JCDecaux API: https://developer.jcdecaux.com
- Apache Kafka Documentation: https://kafka.apache.org/documentation/
- kafka-python Library: https://kafka-python.readthedocs.io/

---

**Lab Course**: Real-time Data Stream Management  
**Adapted from**: Open Classroom MOOC - "Gérez des flux de données temps réel"   
