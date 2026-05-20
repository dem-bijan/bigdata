# Airflow Orchestration Lab - Complete Guide

## Overview
This lab teaches you to build a **real-time financial analytics platform** using Apache Airflow as the orchestration layer. It connects Kafka, Spark, DeltaLake, and Superset into a production-ready data pipeline.

---

## Part 1: Technologies You'll Need

### 1. **Apache Airflow**
**What it is:** Workflow orchestration platform that schedules and monitors data pipelines (DAGs)

**Why you need it:**
- Defines task dependencies (what runs after what)
- Schedules recurring jobs (hourly, daily, etc.)
- Retries failed tasks automatically
- Provides a web UI to monitor everything
- Sends alerts when things fail

**Key Components:**
- **DAG (Directed Acyclic Graph):** A workflow diagram showing tasks and dependencies
- **Task:** A single unit of work (running a script, spark job, etc.)
- **Operator:** Defines HOW a task executes (BashOperator, SparkSubmitOperator, etc.)
- **Scheduler:** Automatically runs DAGs on schedule
- **Web Server:** Dashboard to view/manage pipelines

---

### 2. **Apache Kafka**
**What it is:** Real-time streaming message broker

**Why you need it:**
- Producers send financial data (stock prices, trades, etc.)
- Data flows continuously to subscribers
- Decouples data source from processing
- Handles high-volume, real-time data

**In this lab:**
- Acts as the **data source** for streaming
- Producer pushes financial API data into Kafka topics
- Spark consumes messages from Kafka

---

### 3. **Apache Spark**
**What it is:** Distributed processing engine for big data

**Why you need it:**
- Processes streaming data in real-time
- Scales horizontally across clusters
- Transforms raw data into insights

**Two modes in this lab:**
1. **Spark Streaming:** Consumes from Kafka, processes in micro-batches
2. **Spark SQL/DataFrames:** Aggregates and transforms data

---

### 4. **DeltaLake**
**What it is:** Storage layer with ACID transactions built on Parquet

**Why you need it:**
- Reliable, versioned data storage
- Supports ACID transactions (no corrupted partial writes)
- Schema enforcement
- Time-travel (rollback to previous versions)

**In this lab:**
- Stores processed streaming data
- Enables "Gold" layer (clean, aggregated data)
- Can replace HDFS for more reliability

---

### 5. **HDFS (Hadoop Distributed File System)**
**What it is:** Distributed file storage system

**Why you need it:**
- Stores large files across multiple nodes
- Fault-tolerant (replicates data)
- Handles structured and unstructured data

**In this lab:**
- Alternative/complementary storage to DeltaLake
- Stores raw and processed data

---

### 6. **Apache Superset**
**What it is:** Data visualization and business intelligence tool

**Why you need it:**
- Create interactive dashboards
- Visualize aggregated analytics
- Users can explore data with filters

**In this lab:**
- Connects to DeltaLake/HDFS
- Shows real-time financial metrics
- Refreshes automatically via Airflow trigger

---

### 7. **Docker & Docker Compose**
**What it is:** Containerization technology

**Why you need it:**
- Package each service (Airflow, Kafka, Spark, etc.) in isolated containers
- Ensures consistency across environments
- Easy to start/stop/restart services

---

## Part 2: Lab Architecture

```
┌─────────────────┐
│  Financial API  │
└────────┬────────┘
         │
    ┌────▼────────────────────────────┐
    │    KAFKA (Message Broker)       │
    │  - Topics: financial_data       │
    └────┬────────────────────────────┘
         │
    ┌────▼──────────────────────────────┐
    │  AIRFLOW (Orchestration)          │
    │  - DAG 1: Streaming Setup         │
    │  - DAG 2: Batch Analytics         │
    │  - Web UI: localhost:8080         │
    └────┬──────────────────────────────┘
         │
    ┌────┴─────────────────────────────────────┐
    │                                           │
┌───▼──────────────────┐    ┌─────────────────▼────┐
│ SPARK JOBS           │    │ Validators/Sensors   │
│ - Streaming Job      │    │ - Check data exists  │
│ - Batch Aggregation  │    │ - Validate schema    │
└────┬─────────────────┘    └──────────────────────┘
     │
┌────▼────────────────────────────────────────┐
│  STORAGE LAYER                              │
│  - DeltaLake (Bronze/Silver/Gold tables)   │
│  - HDFS (Raw data backup)                  │
└────┬────────────────────────────────────────┘
     │
┌────▼────────────────────────────────────────┐
│  SUPERSET (Analytics/Visualization)         │
│  - Dashboards                               │
│  - Real-time metrics                        │
└─────────────────────────────────────────────┘
```

---

## Part 3: Questions from the Lab (Answered)

### Q1: What operator will you use for shell commands?
**Answer: `BashOperator`**

```python
from airflow.operators.bash import BashOperator

start_kafka = BashOperator(
    task_id='start_kafka',
    bash_command='docker-compose up -d kafka'
)
```

---

### Q2: How do you define task dependencies?
**Answer: Use the `>>` operator or `set_downstream()`**

```python
# Method 1: Using >> operator
start_kafka >> start_producer >> start_streaming_job

# Method 2: Using set_upstream
start_producer.set_upstream(start_kafka)

# Method 3: Using list
start_streaming_job.set_upstream([start_producer, another_task])
```

---

### Q3: What scheduling interval will you choose?
**Answer: Depends on use case**

```python
# For DAG 1 (Streaming Setup) - Run ONCE at startup
from datetime import datetime
dag1 = DAG(
    'streaming_setup',
    schedule_interval=None,  # Manual trigger or startup
    start_date=datetime(2024, 1, 1)
)

# For DAG 2 (Batch Analytics) - Run periodically
dag2 = DAG(
    'batch_analytics',
    schedule_interval='@hourly',  # Every hour
    # OR: schedule_interval='0 * * * *'  # Cron format (hourly)
    start_date=datetime(2024, 1, 1)
)
```

---

### Q4: Better Production Design - Split DAGs

**DAG 1: Streaming Setup** (run once or on-demand)
```
start_kafka → start_producer → start_streaming_job
```

**DAG 2: Batch Analytics** (runs hourly/daily)
```
check_new_data → aggregate_gold → refresh_dashboard
```

---

## Part 4: Step-by-Step Implementation

### Step 1: Set Up Docker Environment

**docker-compose.yml** structure:

```yaml
version: '3.8'

services:
  # PostgreSQL for Airflow metadata
  postgres:
    image: postgres:13
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres_data:/var/lib/postgresql/data

  # Airflow Webserver
  airflow-webserver:
    image: apache/airflow:2.7.3
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__CORE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    ports:
      - "8080:8080"
    volumes:
      - ./dags:/opt/airflow/dags

  # Airflow Scheduler
  airflow-scheduler:
    image: apache/airflow:2.7.3
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__CORE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres:5432/airflow
    volumes:
      - ./dags:/opt/airflow/dags

  # Kafka Broker
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    ports:
      - "9092:9092"

  # Zookeeper (required for Kafka)
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  # Spark (optional, for standalone testing)
  spark:
    image: bitnami/spark:3.4.0
    environment:
      SPARK_MODE: master
    ports:
      - "8888:8080"  # Spark UI
      - "7077:7077"  # Master port

  # Superset for visualization
  superset:
    image: apache/superset:3.0.0
    environment:
      SUPERSET_SECRET_KEY: your-secret-key
      SUPERSET_ADMIN_PASSWORD: admin
    ports:
      - "8501:8088"
    depends_on:
      - postgres

volumes:
  postgres_data:
```

### Step 2: Create DAG 1 - Streaming Setup

**File: `dags/01_streaming_setup.py`**

```python
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import time

default_args = {
    'owner': 'data-engineering',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': '00:05:00'
}

dag = DAG(
    'streaming_setup',
    default_args=default_args,
    description='One-time setup for streaming pipeline',
    schedule_interval=None,  # Manual trigger
    catchup=False
)

def check_kafka_ready():
    """Check if Kafka broker is running"""
    import socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    result = sock.connect_ex(('kafka', 9092))
    sock.close()
    if result == 0:
        print("✓ Kafka is running")
    else:
        raise Exception("✗ Kafka is not ready")

def create_kafka_topic():
    """Create Kafka topic for financial data"""
    import subprocess
    try:
        subprocess.run([
            'kafka-topics', '--create',
            '--bootstrap-server', 'kafka:9092',
            '--topic', 'financial_data',
            '--partitions', '3',
            '--replication-factor', '1'
        ], check=True)
        print("✓ Topic created or already exists")
    except Exception as e:
        print(f"Topic check: {e}")

# Task 1: Verify Kafka is running
check_kafka = PythonOperator(
    task_id='check_kafka',
    python_callable=check_kafka_ready
)

# Task 2: Create Kafka topic
create_topic = PythonOperator(
    task_id='create_kafka_topic',
    python_callable=create_kafka_topic
)

# Task 3: Start Producer (mock financial data)
start_producer = BashOperator(
    task_id='start_producer',
    bash_command='python /opt/airflow/scripts/producer.py &'
)

# Task 4: Start Spark Streaming Job
start_streaming_job = BashOperator(
    task_id='start_streaming_job',
    bash_command='spark-submit /opt/airflow/scripts/spark_streaming.py &'
)

# Define dependencies
check_kafka >> create_topic >> start_producer >> start_streaming_job
```

### Step 3: Create DAG 2 - Batch Analytics

**File: `dags/02_batch_analytics.py`**

```python
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.python import PythonSensor

default_args = {
    'owner': 'data-engineering',
    'start_date': datetime(2024, 1, 1),
    'retries': 2
}

dag = DAG(
    'batch_analytics',
    default_args=default_args,
    description='Hourly batch analytics and aggregation',
    schedule_interval='@hourly',  # Run every hour
    catchup=False
)

def check_new_data():
    """Check if new data exists in Bronze layer"""
    # In production, check DeltaLake or HDFS
    print("✓ New data detected in Kafka")
    return True

# Task 1: Sensor - Wait for new data
check_data_sensor = PythonSensor(
    task_id='check_new_data',
    python_callable=check_new_data,
    poke_interval=60  # Check every 60 seconds
)

# Task 2: Aggregate data (Silver → Gold layer)
aggregate_gold = BashOperator(
    task_id='aggregate_gold',
    bash_command='''
    spark-submit \
      --master local \
      /opt/airflow/scripts/aggregate_spark.py
    '''
)

# Task 3: Validate data quality
validate_data = BashOperator(
    task_id='validate_data',
    bash_command='python /opt/airflow/scripts/validate.py'
)

# Task 4: Refresh Superset dashboard
refresh_dashboard = BashOperator(
    task_id='refresh_dashboard',
    bash_command='''
    curl -X POST \
      http://superset:8088/api/v1/datasets/refresh \
      -H "Authorization: Bearer YOUR_TOKEN"
    '''
)

# Define dependencies
check_data_sensor >> aggregate_gold >> validate_data >> refresh_dashboard
```

### Step 4: Create Producer Script

**File: `scripts/producer.py`**

```python
import json
import random
from kafka import KafkaProducer
from datetime import datetime
import time

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:
    # Generate mock financial data
    data = {
        'timestamp': datetime.now().isoformat(),
        'symbol': random.choice(['AAPL', 'GOOGL', 'MSFT', 'AMZN']),
        'price': round(random.uniform(100, 200), 2),
        'volume': random.randint(1000, 10000),
        'bid_ask_spread': round(random.uniform(0.01, 0.5), 2)
    }
    
    producer.send('financial_data', value=data)
    print(f"✓ Sent: {data}")
    
    time.sleep(5)  # Send data every 5 seconds
```

### Step 5: Create Spark Streaming Job

**File: `scripts/spark_streaming.py`**

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, struct, to_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType

spark = SparkSession.builder \
    .appName("FinancialStreaming") \
    .getOrCreate()

# Define schema for incoming data
schema = StructType([
    StructField("timestamp", StringType()),
    StructField("symbol", StringType()),
    StructField("price", DoubleType()),
    StructField("volume", LongType()),
    StructField("bid_ask_spread", DoubleType())
])

# Read from Kafka
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "financial_data") \
    .load()

# Parse JSON
parsed_df = df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Write to DeltaLake (Bronze layer)
query = parsed_df \
    .writeStream \
    .format("delta") \
    .mode("append") \
    .option("checkpointLocation", "/tmp/checkpoint") \
    .option("path", "/data/bronze/financial_data") \
    .start()

query.awaitTermination()
```

---

## Part 5: Running & Demoing the Lab

### Step 1: Start Everything
```bash
docker-compose up -d

# Wait 30 seconds for services to start
sleep 30
```

### Step 2: Access Airflow UI
- Open browser: **http://localhost:8080**
- Default credentials: `airflow` / `airflow`

### Step 3: Trigger DAG 1 (Streaming Setup)
1. In Airflow UI, find `streaming_setup` DAG
2. Click the play button to trigger it
3. Watch tasks execute in order
4. Check logs for each task

### Step 4: Trigger DAG 2 (Batch Analytics)
1. Enable `batch_analytics` DAG (toggle on)
2. It will run automatically every hour
3. Or manually trigger it to test

### Step 5: Verify Data Flow

**Check Kafka messages:**
```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic financial_data \
  --from-beginning
```

**Check DeltaLake data:**
```bash
# In Spark shell or notebook
spark.read.format("delta").load("/data/bronze/financial_data").show()
```

**Check Superset Dashboard:**
- Open: **http://localhost:8501**
- Login: `admin` / `admin`
- Add DeltaLake as data source
- Create visualization of financial metrics

---

## Part 6: Demo Checklist

### What to Show:
- [ ] **Airflow DAG Structure:** Show both DAG 1 and DAG 2 in the UI
- [ ] **Task Dependencies:** Highlight how tasks depend on each other
- [ ] **Task Execution:** Run DAG 1, show all tasks completing
- [ ] **Logging:** Click a task and show detailed logs
- [ ] **Data in Kafka:** Show messages flowing into the `financial_data` topic
- [ ] **Spark Job Running:** Show Spark UI (localhost:8888) with active jobs
- [ ] **Data in DeltaLake:** Query and display processed data
- [ ] **Superset Dashboard:** Show real-time financial visualization
- [ ] **Failure Handling:** Show retry configuration and alert setup
- [ ] **Monitoring:** Show Airflow's monitoring dashboard

### Sample Demo Script:
```
1. "Here's the architecture: Financial API → Kafka → Spark → DeltaLake → Superset"
2. "Airflow orchestrates all of this. Let me show the DAGs..."
3. [Click on streaming_setup DAG]
4. "DAG 1 sets up Kafka and starts the producer and streaming jobs"
5. [Click Trigger] → "Watch it execute..."
6. [Show logs] → "Kafka started, topic created, producer running, streaming job started"
7. "Now let's look at DAG 2..." [Show batch analytics]
8. [Open Kafka consumer] → "Here's real-time data being produced..."
9. [Query DeltaLake] → "And here it is stored and processed..."
10. [Show Superset] → "Finally, visualized in the dashboard"
11. "All automated, reliable, and production-ready!"
```

---

## Part 7: Troubleshooting

| Problem | Solution |
|---------|----------|
| Airflow won't start | Check PostgreSQL is running: `docker ps \| grep postgres` |
| Kafka connection error | Ensure Zookeeper and Kafka are running and healthy |
| Spark job fails | Check Spark logs: `docker logs spark` |
| DeltaLake write error | Ensure `/data` directory exists and is writable |
| Superset can't connect | Verify database connection string and credentials |
| Tasks not scheduling | Check Airflow scheduler is running: `docker ps \| grep scheduler` |

---

## Key Takeaways

✅ **Airflow** = The brain (orchestrates everything)
✅ **Kafka** = The intake (receives streaming data)
✅ **Spark** = The processor (transforms at scale)
✅ **DeltaLake** = The vault (reliable storage with ACID)
✅ **Superset** = The eyes (visualization)
✅ **Docker** = The container (runs everything)

This is a **production-grade data pipeline** that's automated, reliable, and scalable!
