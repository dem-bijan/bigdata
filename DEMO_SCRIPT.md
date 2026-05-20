# AIRFLOW ORCHESTRATION LAB - COMPLETE DEMO SCRIPT

## Prerequisites
- Docker & Docker Compose installed
- 8GB RAM minimum
- 10GB disk space
- All provided files in the correct directory structure

---

## DIRECTORY STRUCTURE

```
project_root/
├── docker-compose.yml
├── dags/
│   ├── 01_streaming_setup.py
│   └── 02_batch_analytics.py
├── scripts/
│   ├── producer.py
│   ├── spark_streaming.py
│   ├── aggregate_bronze_silver.py
│   ├── aggregate_silver_gold.py
│   └── validate.py
└── README.md
```

---

## STEP-BY-STEP SETUP & DEMO

### STEP 1: Prepare Environment (5 minutes)

```bash
# 1.1 Create project directory
mkdir -p airflow_lab
cd airflow_lab

# 1.2 Create necessary subdirectories
mkdir -p dags scripts logs config data/bronze data/silver data/gold

# 1.3 Copy all files to appropriate locations
# Copy docker-compose.yml to project_root/
# Copy 01_streaming_setup.py to dags/
# Copy 02_batch_analytics.py to dags/
# Copy producer.py to scripts/
# Copy spark_streaming.py to scripts/
# etc.

# 1.4 Verify structure
tree . -L 2
# Expected output shows the structure above
```

### STEP 2: Start All Services (10 minutes)

```bash
# 2.1 Start Docker containers (this will take 3-5 minutes)
docker-compose up -d

# 2.2 Verify all services are running
docker-compose ps

# Expected output:
# NAME                COMMAND                  STATUS
# postgres_airflow    "postgres"              Up (healthy)
# zookeeper          "..."                   Up (healthy)
# kafka              "..."                   Up (healthy)
# airflow_webserver  "..."                   Up
# airflow_scheduler  "..."                   Up
# spark_master       "..."                   Up
# spark_worker       "..."                   Up
# minio              "..."                   Up
# superset           "..."                   Up
# hdfs_namenode      "..."                   Up (healthy)
# hdfs_datanode      "..."                   Up (healthy)

# 2.3 Check logs if any service failed
docker-compose logs postgres_airflow
docker-compose logs airflow_webserver
docker-compose logs kafka

# 2.4 Wait for Airflow to initialize (30 seconds)
echo "⏳ Waiting for Airflow initialization..."
sleep 30

# 2.5 Verify Airflow is accessible
curl -s http://localhost:8080/health | python -m json.tool
# Should return JSON with healthy status
```

### STEP 3: Access Airflow Web UI (2 minutes)

```bash
# 3.1 Open browser to Airflow
# URL: http://localhost:8080
# Login: airflow / airflow

# 3.2 Check DAG files are loaded
# You should see:
#   - streaming_setup DAG
#   - batch_analytics DAG

# 3.3 If DAGs don't appear:
docker-compose logs airflow_scheduler | tail -20
# Look for any error messages about DAG parsing

# 3.4 Force DAG refresh (if needed)
docker-compose exec airflow_webserver airflow dags list
```

---

## DEMO PART 1: STREAMING SETUP (15 minutes)

### Execute DAG 1

```bash
# In Airflow Web UI:
# 1. Click on "streaming_setup" DAG
# 2. Click the play button in the top right
# 3. Select "Trigger DAG"
# 4. Click "Trigger"

# Or via CLI:
docker-compose exec airflow_webserver \
  airflow dags trigger streaming_setup
```

### Monitor the DAG Execution

```bash
# Watch the DAG run in real-time (opens UI in browser)
# URL: http://localhost:8080/dags/streaming_setup/grid

# Tasks should execute in this order:
1. check_kafka_health          ✅ (should pass immediately)
2. create_kafka_topic          ✅ (creates or skips if exists)
3. verify_producer_ready       ✅ (checks script exists)
4. verify_spark_ready          ✅ (connects to Spark)
5. start_producer              ✅ (starts generating data)
6. start_streaming_job         ✅ (starts Spark streaming)
7. verify_data_flow            ✅ (confirms Kafka has messages)
8. print_summary               ✅ (shows completion summary)
```

### Check Task Logs

```bash
# In Airflow UI:
# Click on each task box → View Logs

# Or via CLI - check producer logs:
docker exec airflow_webserver tail -f /tmp/producer.log

# Or via CLI - check Spark logs:
docker exec airflow_webserver tail -f /tmp/spark_streaming.log
```

### Verify Kafka Messages

```bash
# In a new terminal, consume messages from Kafka:
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic financial_data \
  --from-beginning \
  --max-messages 10 \
  --timeout-ms 5000

# Expected output - JSON messages:
# {
#   "timestamp": "2024-01-15T10:30:45.123Z",
#   "symbol": "AAPL",
#   "price": 175.45,
#   "volume": 25000,
#   "bid_ask_spread": 0.15,
#   ...
# }
```

### Check Spark UI

```bash
# Open Spark Master UI
# URL: http://localhost:8888

# You should see:
# - "FinancialStreaming" application running
# - Input rate from Kafka
# - Processing rate
# - Task progress
```

---

## DEMO PART 2: BATCH ANALYTICS (10 minutes)

### Trigger DAG 2

```bash
# In Airflow Web UI:
# 1. Click on "batch_analytics" DAG
# 2. Click the play button
# 3. Select "Trigger DAG"

# Or via CLI:
docker-compose exec airflow_webserver \
  airflow dags trigger batch_analytics
```

### Monitor Batch Execution

```bash
# URL: http://localhost:8080/dags/batch_analytics/grid

# Tasks should execute:
1. check_new_data              ✅ (waits for Kafka messages)
2. get_data_statistics         ✅ (collects stats)
3. validate_data_quality       ✅ (runs quality checks)
4. aggregate_bronze_to_silver  ✅ (Spark aggregation)
5. aggregate_silver_to_gold    ✅ (More aggregation)
6. compute_analytics_metrics   ✅ (Calculates KPIs)
7. refresh_superset_dashboard  ✅ (Updates visualizations)
8. archive_processing_logs     ✅ (Archives logs)
9. print_batch_summary         ✅ (Final summary)
```

### View Batch Results

```bash
# In Airflow UI, click the last task "print_batch_summary" → View Logs
# You'll see output like:

==================================================
✅ BATCH ANALYTICS RUN COMPLETED SUCCESSFULLY
==================================================

Pipeline Summary:
  ✅ Data validation passed
  ✅ Bronze → Silver aggregation completed
  ✅ Silver → Gold aggregation completed
  ✅ Analytics metrics computed
  ✅ Superset dashboards refreshed
  ✅ Logs archived

Key Metrics:
  "avg_price": 150.25,
  "max_price": 199.99,
  "min_price": 100.01,
  "total_volume": 1500000,
  ...
```

---

## DEMO PART 3: DATA FLOW VISUALIZATION (10 minutes)

### Check Data in DeltaLake/HDFS

```bash
# Via Spark shell (in a separate terminal):
docker-compose exec spark_master spark-shell

# In Spark shell, run:
spark.read.format("delta").load("/data/bronze/financial_data").show()
# OR
spark.read.parquet("/data/bronze/financial_data").show()
```

### Check Kafka Topic Metrics

```bash
# Describe the topic:
docker exec kafka kafka-topics \
  --describe \
  --bootstrap-server localhost:9092 \
  --topic financial_data

# Expected output:
# Topic: financial_data
# PartitionCount: 3
# ReplicationFactor: 1
# Partitions:
#   Topic: financial_data Partition: 0 Leader: 1 Replicas: 1 Isr: 1
#   Topic: financial_data Partition: 1 Leader: 1 Replicas: 1 Isr: 1
#   Topic: financial_data Partition: 2 Leader: 1 Replicas: 1 Isr: 1
```

### View MinIO/S3 Storage (Optional)

```bash
# Access MinIO UI:
# URL: http://localhost:9001
# Login: minioadmin / minioadmin
# Check uploaded data files
```

### Check HDFS Files

```bash
# List HDFS contents:
docker exec hdfs_namenode hdfs dfs -ls /

# List processed data:
docker exec hdfs_namenode hdfs dfs -ls /data/bronze/
docker exec hdfs_namenode hdfs dfs -ls /data/silver/
docker exec hdfs_namenode hdfs dfs -ls /data/gold/
```

---

## DEMO PART 4: SUPERSET DASHBOARD (10 minutes)

### Access Superset

```bash
# URL: http://localhost:8501
# Login: admin / admin
```

### Create Data Connection

```bash
# 1. Click "+ Data" → "Connect Database"
# 2. Select database type (e.g., Apache Spark, Presto, or Delta Lake)
# 3. Connection string:
#    spark://spark-master:7077
# 4. Click "Connect"
```

### Create Dataset

```bash
# 1. Click "+ Data" → "Create Dataset"
# 2. Select the database you just connected
# 3. Select table (e.g., bronze or gold layer)
# 4. Click "Create Dataset"
```

### Create Visualization

```bash
# 1. Click "+ Dashboard" → "Create New Dashboard"
# 2. Click "+" to add chart
# 3. Select your dataset
# 4. Choose visualization type:
#    - Table: Show raw data
#    - Line Chart: Price trends
#    - Bar Chart: Volume by symbol
#    - Pie Chart: Market cap distribution
# 5. Click "Save"
```

### Example Queries

```sql
-- Average price by symbol
SELECT symbol, AVG(price) as avg_price
FROM financial_data
GROUP BY symbol

-- Volume by symbol
SELECT symbol, SUM(volume) as total_volume
FROM financial_data
GROUP BY symbol

-- Hourly price movement
SELECT 
  DATE_TRUNC('hour', timestamp) as hour,
  symbol,
  AVG(price) as avg_price
FROM financial_data
GROUP BY DATE_TRUNC('hour', timestamp), symbol
ORDER BY hour DESC
```

---

## DEMO PART 5: MONITORING & FAILURES (5 minutes)

### Show Airflow Monitoring Features

```
In Airflow UI:
1. Click "Admin" → "Logs"
   - Shows all task execution logs
   - Searchable by DAG, task, date

2. Click "Admin" → "Task Logs"
   - Detailed logs for each task
   - Shows timing, errors, warnings

3. Click on a DAG → "Tree View" or "Graph View"
   - Visual representation of task dependencies
   - Click task to see status and details
```

### Simulate Task Failure & Retry

```bash
# In Airflow UI:
# 1. Trigger batch_analytics DAG
# 2. Wait for first task to fail
# 3. Observe automatic retry (2 retries configured)
# 4. Task eventually passes or fails
# 5. Check logs to see retry messages
```

### Show Alert Capabilities

```
In Airflow DAGs:
- Each task has 'retries=2' and 'retry_delay' configured
- Failures trigger automatic retries
- Detailed logs help diagnose issues
- In production: Configure email/Slack alerts
```

---

## DEMO SCRIPT FOR PRESENTATION (2-3 minutes)

```
[Screen: Airflow Web UI showing both DAGs]

"Good morning! This is the Financial Analytics Platform 
powered by Apache Airflow. Let me walk you through how 
everything works together.

[Click on streaming_setup DAG]

First, we have the Streaming Setup DAG. This is the backbone 
of our data pipeline. When triggered, it orchestrates:
1. Kafka topic creation
2. Launching a producer that generates financial data
3. Starting our Spark streaming job

[Show the DAG graph with tasks and dependencies]

Notice how tasks are connected with arrows. This shows 
dependencies - each task only runs after the previous one 
completes successfully.

[Click Trigger, then show task execution]

There it goes! Watch the tasks execute in real-time. 
The producer is now continuously sending market data to Kafka.

[Show Kafka messages in terminal]

See? Here we have real financial data flowing through 
the system - stock prices, volumes, bid-ask spreads.

[Show Spark UI - localhost:8888]

And here's Spark processing that data. Notice the 
active job, the input rate, and the micro-batches 
being processed every 30 seconds.

[Switch to batch_analytics DAG]

This is our second DAG - Batch Analytics. It runs every 
hour (or we can trigger it manually). It:
- Validates data quality
- Aggregates raw data into useful insights
- Refreshes our dashboards

[Trigger the DAG and show execution]

Watch the data quality checks, the aggregation 
transforms, and the metrics being calculated.

[Show Superset dashboard - localhost:8501]

Finally, here's where users see the results - our 
Superset dashboard with real-time visualizations 
of financial metrics.

[Scroll through dashboard]

Stock prices, trading volumes, market analysis - 
all automatically refreshed by our Airflow pipeline.

[Show Airflow logs/monitoring]

Everything is monitored and logged. If anything fails, 
Airflow retries automatically, sends alerts, and we have 
complete visibility into what happened.

That's the complete automated pipeline - from financial 
data API, through Kafka, processed by Spark, stored in 
DeltaLake, and visualized in Superset. All orchestrated 
by Airflow. Production-ready, reliable, and scalable!"
```

---

## TROUBLESHOOTING DURING DEMO

| Issue | Solution |
|-------|----------|
| DAGs don't appear in UI | Run `docker-compose restart airflow-scheduler` |
| Kafka connection fails | Check `docker-compose logs kafka` |
| Spark job fails | Check Spark logs: `docker logs spark_master` |
| Superset can't connect | Verify database connection in Superset UI |
| Producer not sending data | Check `/tmp/producer.log` in webserver container |
| Tasks timeout | Increase timeouts in DAG definitions |
| Container won't start | Check available disk/RAM: `docker stats` |
| Ports already in use | Change ports in docker-compose.yml or kill old containers |

---

## CLEANUP AFTER DEMO

```bash
# Stop all containers
docker-compose down

# Remove volumes (WARNING: deletes data)
docker-compose down -v

# View remaining data before cleanup
docker volume ls | grep airflow

# Remove specific volume
docker volume rm airflow_lab_postgres_data
```

---

## KEY METRICS TO HIGHLIGHT

✅ **Automation:** No manual intervention after setup
✅ **Reliability:** Automatic retries on failures
✅ **Scalability:** Spark distributed processing
✅ **Data Integrity:** DeltaLake ACID transactions
✅ **Visibility:** Complete monitoring and logging
✅ **Production-Ready:** Error handling, alerting, recovery

---

## QUESTIONS TO ANTICIPATE

**Q: How does Airflow know when to run tasks?**
A: The Scheduler component checks every minute for tasks that need to run based on their schedule_interval. For streaming_setup, it's manual (None). For batch_analytics, it's @hourly.

**Q: What if a task fails?**
A: Airflow automatically retries (2 times in our config) with a 5-minute delay. If it still fails, it's marked as failed and an alert is sent.

**Q: How much data can this handle?**
A: Spark is distributed and can scale to petabytes. Kafka can handle millions of messages per second. DeltaLake can store unlimited data in cloud storage.

**Q: Is this production-ready?**
A: Yes! This demo includes: error handling, retries, logging, monitoring, distributed processing, and ACID transactions. In production, add: high availability, authentication, data encryption, disaster recovery.

---

## SUCCESS CRITERIA FOR DEMO

✅ All 8 tasks in streaming_setup complete successfully
✅ Kafka messages visible in console consumer
✅ Spark job appears in Spark UI
✅ All 9 tasks in batch_analytics complete
✅ Data appears in Superset dashboard
✅ No errors in Airflow logs
✅ Total demo time: 45-60 minutes
