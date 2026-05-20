# AIRFLOW LAB - QUICK REFERENCE GUIDE

## 🎯 What This Lab Teaches

A **production-grade real-time data pipeline** combining:
- **Airflow** → Orchestrates everything
- **Kafka** → Real-time data streaming
- **Spark** → Distributed processing
- **DeltaLake** → Reliable storage
- **Superset** → BI dashboards
- **Docker** → Container orchestration

---

## 📊 Architecture at a Glance

```
Financial API Data 
        ↓
    KAFKA (broker)
    - Topic: financial_data
    - 3 partitions
        ↓
AIRFLOW (orchestrator)
    ├─ DAG 1: Streaming Setup (manual trigger)
    └─ DAG 2: Batch Analytics (hourly)
        ↓
SPARK (processor)
    - Streaming job: Consumes Kafka
    - Batch job: Aggregates data
        ↓
DELTALAKE/HDFS (storage)
    - Bronze: Raw data
    - Silver: Cleaned data
    - Gold: Aggregated insights
        ↓
SUPERSET (visualization)
    - Real-time dashboards
    - KPIs and metrics
```

---

## 🚀 Quick Start

### 1. Setup (5 minutes)
```bash
# Navigate to project
cd /path/to/airflow_lab

# Create directories
mkdir -p dags scripts logs config data/{bronze,silver,gold}

# Copy all provided files to correct locations
# - docker-compose.yml → root
# - *_*.py → dags/
# - producer.py, spark*.py → scripts/
```

### 2. Start Services (3 minutes)
```bash
docker-compose up -d
sleep 30  # Wait for initialization
```

### 3. Run Demo (45 minutes)
```bash
# Open Airflow UI
http://localhost:8080
# Login: airflow / airflow

# Trigger DAG 1
# Trigger DAG 2
# Monitor execution
# Check Superset dashboard
```

---

## 🌐 All URLs

| Service | URL | Login | Purpose |
|---------|-----|-------|---------|
| **Airflow** | http://localhost:8080 | airflow/airflow | Orchestration UI |
| **Spark Master** | http://localhost:8888 | - | Job monitoring |
| **Superset** | http://localhost:8501 | admin/admin | BI Dashboard |
| **MinIO** | http://localhost:9001 | minioadmin/minioadmin | S3 Storage |
| **HDFS NameNode** | http://localhost:9870 | - | File storage |
| **PostgreSQL** | localhost:5432 | airflow/airflow | Metadata DB |
| **Kafka** | localhost:9092 | - | Message broker |
| **Zookeeper** | localhost:2181 | - | Kafka coordinator |

---

## 🛠️ Essential Docker Commands

```bash
# View all running containers
docker-compose ps

# View logs for a service
docker-compose logs airflow_webserver
docker-compose logs kafka
docker-compose logs spark_master

# Follow logs in real-time
docker-compose logs -f airflow_scheduler

# Execute command in container
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
docker exec spark_master spark-submit --version

# Stop all services
docker-compose down

# Stop and remove volumes (WARNING: deletes data)
docker-compose down -v

# Restart a specific service
docker-compose restart airflow_webserver
```

---

## 📋 DAG Information

### DAG 1: Streaming Setup
```
schedule_interval: None (manual trigger only)
max_tasks: 8
estimated_runtime: 2-5 minutes

Tasks:
1. check_kafka_health        → Verify Kafka is running
2. create_kafka_topic        → Create 'financial_data' topic
3. verify_producer_ready     → Check producer script exists
4. verify_spark_ready        → Verify Spark cluster ready
5. start_producer            → Start generating data
6. start_streaming_job       → Start Spark streaming
7. verify_data_flow          → Confirm Kafka has messages
8. print_summary             → Show completion summary

Dependencies:
check_kafka → create_topic → [verify_producer, verify_spark] 
           → start_producer → start_streaming → verify_flow → summary
```

### DAG 2: Batch Analytics
```
schedule_interval: @hourly (every hour at :00)
max_tasks: 9
estimated_runtime: 5-10 minutes

Tasks:
1. check_new_data            → Sensor: wait for data
2. get_data_statistics       → Collect metrics
3. validate_data_quality     → Run quality checks
4. aggregate_bronze_silver   → Clean data
5. aggregate_silver_gold     → Aggregate insights
6. compute_analytics_metrics → Calculate KPIs
7. refresh_superset_dashboard → Update visualizations
8. archive_processing_logs   → Archive for audit
9. print_batch_summary       → Show completion

Dependencies:
check_data → statistics → validation → bronze_silver → silver_gold 
          → compute_metrics → refresh_superset → archive → summary
```

---

## 🔍 Kafka Essentials

```bash
# List topics
docker exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# Describe topic
docker exec kafka kafka-topics \
  --describe \
  --bootstrap-server localhost:9092 \
  --topic financial_data

# Consume messages (first 5)
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic financial_data \
  --from-beginning \
  --max-messages 5

# Check topic offsets
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group spark-streaming

# Delete topic (if needed)
docker exec kafka kafka-topics \
  --delete \
  --bootstrap-server localhost:9092 \
  --topic financial_data
```

---

## 🔥 Spark Essentials

```bash
# Spark submit basic command
spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --name "JobName" \
  /path/to/script.py

# Check Spark version
docker exec spark_master spark-submit --version

# List running applications (from Spark UI or)
# Access Spark UI at http://localhost:8888

# Kill a Spark job
# Via Spark UI: click "Kill" button
# Or: curl -X POST http://localhost:6066/v1/submissions/kill/[app-id]

# Submit job in background
spark-submit /path/to/script.py &

# Check job logs
docker exec spark_master tail -f /spark/logs/*
```

---

## 💾 DeltaLake/Storage Essentials

```bash
# List files in HDFS
docker exec hdfs_namenode hdfs dfs -ls /

# List processed data
docker exec hdfs_namenode hdfs dfs -ls /data/bronze/
docker exec hdfs_namenode hdfs dfs -ls /data/silver/
docker exec hdfs_namenode hdfs dfs -ls /data/gold/

# Read a file
docker exec hdfs_namenode hdfs dfs -cat /path/to/file

# Delete files (if needed)
docker exec hdfs_namenode hdfs dfs -rm -r /data/bronze/

# Check HDFS status
docker exec hdfs_namenode hadoop dfsadmin -report
```

---

## 📊 Airflow Essentials

```bash
# List all DAGs
docker exec airflow_webserver airflow dags list

# Trigger a DAG programmatically
docker exec airflow_webserver \
  airflow dags trigger streaming_setup

# Check DAG syntax
docker exec airflow_webserver \
  airflow dags validate /opt/airflow/dags/01_streaming_setup.py

# View task logs
docker exec airflow_webserver \
  airflow tasks logs streaming_setup check_kafka_health \
  -e 2024-01-15T10:00:00+00:00

# List task instances
docker exec airflow_webserver \
  airflow tasks list streaming_setup

# Reset a task (re-run)
docker exec airflow_webserver \
  airflow tasks clear streaming_setup \
  -t check_kafka_health

# View connections
docker exec airflow_webserver \
  airflow connections list
```

---

## 🎬 Common Demo Scenarios

### Scenario 1: Fresh Start (First Time)
```bash
1. docker-compose up -d
2. Wait 30 seconds
3. Trigger streaming_setup (in Airflow UI)
4. Wait 2-5 minutes
5. Monitor all tasks complete
6. Trigger batch_analytics
7. Check Superset dashboard
```

### Scenario 2: Quick Re-demo (Services Still Running)
```bash
1. Check http://localhost:8080 (Airflow)
2. Trigger streaming_setup
3. While that runs, open http://localhost:8888 (Spark)
4. Show Kafka messages: docker exec kafka kafka-console-consumer...
5. After streaming_setup completes, trigger batch_analytics
6. Show Superset dashboard
```

### Scenario 3: Troubleshooting
```bash
# Check what's wrong
docker-compose ps              # See if services are running
docker-compose logs postgres   # Check database
docker-compose logs kafka      # Check broker
docker-compose logs airflow_webserver  # Check web

# Fix and restart
docker-compose restart [service_name]
# Re-trigger DAG
```

---

## 📊 Data Flows to Demonstrate

### Data Flow 1: Real-Time Streaming
```
Producer generates data
    ↓
Kafka receives (financial_data topic)
    ↓
Spark Streaming consumes
    ↓
Writes to DeltaLake (Bronze layer)
    ↓ (immediately)
Available for queries
```

### Data Flow 2: Batch Processing
```
Kafka accumulates data (1 hour)
    ↓
Batch Analytics DAG triggers
    ↓
Spark aggregates Bronze → Silver
    ↓
Spark aggregates Silver → Gold
    ↓
Superset refreshes visualizations
    ↓ (immediately)
Users see updated dashboards
```

---

## 🎯 What to Show in Demo

| Item | How to Show | Expected Result |
|------|------------|-----------------|
| **DAG Structure** | Airflow UI → Graph View | Task dependencies visible |
| **Task Execution** | Click on task → View Logs | Task output and timing |
| **Kafka Data** | `docker exec kafka...` | JSON messages flowing |
| **Spark Job** | Spark UI (localhost:8888) | Active job with progress |
| **Processed Data** | `docker exec spark_master spark-shell` | Data in DeltaLake |
| **Superset Dashboard** | localhost:8501 | Real-time visualizations |
| **Failure Handling** | Task logs → Show retries | Automatic retry messages |
| **Monitoring** | Airflow Admin → Logs | Complete audit trail |

---

## ❌ Common Issues & Fixes

| Problem | Cause | Solution |
|---------|-------|----------|
| DAGs don't appear | Scheduler not processing | `docker-compose restart airflow-scheduler` |
| Kafka connection error | Broker not ready | Wait 30s, check `docker-compose ps` |
| Spark job fails | Missing libraries | Check Spark logs: `docker logs spark_master` |
| Airflow UI won't load | Web server crashed | `docker-compose restart airflow-webserver` |
| Tasks timeout | Processing too slow | Increase timeout in DAG: `execution_timeout` |
| Producer not sending data | Script error | Check `/tmp/producer.log` in container |
| Superset can't connect | DB credentials wrong | Verify in Superset UI settings |
| Out of memory | Too many containers | Reduce services or increase Docker memory |

---

## 🔐 Security Notes (For Production)

In this **demo/lab**, we use:
- Default passwords (airflow/airflow)
- No authentication on services
- Localhost connections only

**In production, add:**
- Strong passwords
- LDAP/OAuth authentication
- TLS/SSL encryption
- Network isolation
- Access control lists
- Data encryption at rest

---

## 📚 Technology Summary

| Tech | What It Does | Why It Matters |
|------|-------------|----------------|
| **Airflow** | Orchestrates workflows | Automates complex data pipelines |
| **Kafka** | Streams messages | Real-time data ingestion at scale |
| **Spark** | Distributed processing | Fast, scalable data transformation |
| **DeltaLake** | ACID storage | Reliable, versioned data with rollback |
| **Superset** | Dashboards | Users understand data visually |
| **Docker** | Containerization | Reproducible, deployable infrastructure |

---

## 🎓 Key Learnings

✅ Airflow handles **orchestration** (what runs when)
✅ Kafka handles **ingestion** (real-time data capture)
✅ Spark handles **processing** (distributed transformation)
✅ DeltaLake handles **storage** (reliable, versioned data)
✅ Superset handles **visualization** (BI dashboards)
✅ Docker handles **deployment** (reproducible infrastructure)

---

## 📞 Debugging Checklist

- [ ] Are all containers running? → `docker-compose ps`
- [ ] Is Airflow responsive? → http://localhost:8080
- [ ] Are DAGs visible? → Airflow UI → DAGs tab
- [ ] Is Kafka working? → `docker exec kafka kafka-topics --list`
- [ ] Is Spark working? → http://localhost:8888
- [ ] Are tasks executing? → Airflow UI → Graph View
- [ ] Is data flowing? → `docker exec kafka kafka-console-consumer...`
- [ ] Is Superset connected? → Superset UI → Data sources
- [ ] Are logs clear? → `docker-compose logs [service]`

---

## 🚀 After the Demo

1. **Keep running:** Services continue operating
2. **DAG 2 will run hourly:** Batch analytics automatically triggers
3. **Data accumulates:** Each hour adds more processed data
4. **Check metrics:** Superset dashboard updates automatically
5. **Monitor:** Use Airflow UI for health checks

---

## 📖 Related Files

- `AIRFLOW_LAB_COMPLETE_GUIDE.md` - Detailed explanations
- `DEMO_SCRIPT.md` - Presentation script
- `docker-compose.yml` - Container orchestration
- `01_streaming_setup.py` - First DAG
- `02_batch_analytics.py` - Second DAG
- `producer.py` - Data generation
- `spark_streaming.py` - Stream processing

---

## 🎯 Success = All Green ✅

- All DAGs visible in Airflow
- All tasks execute successfully
- Data flows through Kafka
- Spark shows active jobs
- DeltaLake contains data
- Superset displays dashboard
- No errors in logs
- Demo completes in 45-60 minutes
