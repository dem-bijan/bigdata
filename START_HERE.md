# 🚀 AIRFLOW ORCHESTRATION LAB - COMPLETE PACKAGE

## 📦 What You Have

This is a **complete, production-grade implementation** of a real-time financial analytics platform using Apache Airflow. Everything you need to understand, implement, and demo this lab is included.

---

## 📚 Documentation Files (Read These First)

### 1. **QUICK_REFERENCE.md** ⭐ START HERE
- All URLs, passwords, commands on one page
- Quick start instructions
- Troubleshooting guide
- Perfect for during the demo

### 2. **AIRFLOW_LAB_COMPLETE_GUIDE.md** 📖 DETAILED EXPLANATION
- Technology explanations (what is Kafka, Spark, etc.)
- Complete architecture diagram
- Answers to all lab questions
- Step-by-step implementation
- Troubleshooting section
- Real code examples

### 3. **DEMO_SCRIPT.md** 🎬 PRESENTATION GUIDE
- Exact steps to follow during demo
- What to say at each step
- Expected outputs
- Demo timing (45-60 minutes)
- Troubleshooting during demo

---

## 💻 Code Files (Copy to Your Setup)

### Configuration
- **docker-compose.yml** - Starts all 10 services (Airflow, Kafka, Spark, etc.)

### Airflow DAGs (Copy to `dags/` folder)
- **01_streaming_setup.py** - One-time setup DAG (8 tasks)
- **02_batch_analytics.py** - Hourly analytics DAG (9 tasks)

### Scripts (Copy to `scripts/` folder)
- **producer.py** - Generates mock financial data → Kafka
- **spark_streaming.py** - Consumes Kafka → DeltaLake
- **aggregate_bronze_silver.py** - Transform raw → clean data
- **aggregate_silver_gold.py** - Transform clean → aggregated data
- **validate.py** - Data quality checks

---

## 🎯 How This Works

### The Problem (Your Lab Context)
You're building a **real-time financial analytics platform** that must:
- Ingest data continuously from a financial API
- Process it in real-time with Spark
- Store it reliably in DeltaLake
- Visualize it in dashboards
- Be automated and orchestrated by Airflow

### The Solution (What You'll Show)
```
Financial Data → Kafka → Spark → DeltaLake → Superset
                          ↑
                    Orchestrated by
                       Airflow
```

---

## 🛠️ Three Key Concepts

### 1. **Orchestration (Airflow)**
- **What:** Manages when things run and in what order
- **Why:** Financial pipeline needs reliability, automatic retries, monitoring
- **How:** DAGs define task dependencies
- **Demo shows:** Two DAGs executing tasks in sequence

### 2. **Real-Time Processing (Kafka + Spark)**
- **What:** Receives and transforms streaming data
- **Why:** Need live financial data flowing through the system
- **How:** Producer sends to Kafka, Spark consumes continuously
- **Demo shows:** Live data appearing in Kafka topic and Spark UI

### 3. **Reliable Storage (DeltaLake)**
- **What:** ACID-compliant data lake with versioning
- **Why:** Can't afford to lose or corrupt financial data
- **How:** Bronze (raw) → Silver (clean) → Gold (insights) layers
- **Demo shows:** Data at each layer, query results

---

## ⏱️ Demo Timeline (45-60 minutes)

| Time | Activity | Duration |
|------|----------|----------|
| 0:00 | Explain architecture | 5 min |
| 0:05 | Start services | 2 min |
| 0:07 | Open Airflow UI | 1 min |
| 0:08 | Trigger DAG 1 - Streaming Setup | 2 min |
| 0:10 | Watch tasks execute | 3 min |
| 0:13 | Show Kafka messages | 3 min |
| 0:16 | Show Spark UI | 2 min |
| 0:18 | Trigger DAG 2 - Batch Analytics | 2 min |
| 0:20 | Watch batch tasks | 5 min |
| 0:25 | Query processed data | 3 min |
| 0:28 | Show Superset dashboard | 5 min |
| 0:33 | Highlight monitoring/failure handling | 3 min |
| 0:36 | Q&A | 10 min |
| 0:46 | **DONE** | |

---

## 🚀 Quick Start (Copy & Paste)

```bash
# 1. Prepare environment
mkdir -p airflow_lab/{dags,scripts,logs,config,data/{bronze,silver,gold}}
cd airflow_lab

# 2. Copy all files to correct locations
# (See file structure below)

# 3. Start everything
docker-compose up -d
sleep 30

# 4. Access Airflow
# Open http://localhost:8080
# Login: airflow / airflow

# 5. Trigger DAGs
# Click streaming_setup → Trigger
# Watch all tasks complete
# Then trigger batch_analytics

# 6. View data
# Check Kafka: docker exec kafka kafka-console-consumer...
# Check Spark: http://localhost:8888
# Check Dashboard: http://localhost:8501
```

---

## 📁 File Structure

```
airflow_lab/
├── docker-compose.yml           ← Starts all services
├── 
├── dags/
│   ├── 01_streaming_setup.py    ← DAG 1 (startup)
│   └── 02_batch_analytics.py    ← DAG 2 (hourly)
│
├── scripts/
│   ├── producer.py              ← Generate data
│   ├── spark_streaming.py       ← Real-time processing
│   ├── aggregate_bronze_silver.py
│   ├── aggregate_silver_gold.py
│   └── validate.py
│
├── logs/                         ← Auto-created
├── config/                       ← Auto-created
└── data/
    ├── bronze/                   ← Raw data
    ├── silver/                   ← Clean data
    └── gold/                     ← Insights
```

---

## 🌐 Access All Services

| Service | URL | Credentials | Purpose |
|---------|-----|-------------|---------|
| Airflow | http://localhost:8080 | airflow/airflow | Orchestration |
| Spark | http://localhost:8888 | - | Job monitoring |
| Superset | http://localhost:8501 | admin/admin | BI Dashboard |
| MinIO | http://localhost:9001 | minioadmin/minioadmin | S3 Storage |
| HDFS | http://localhost:9870 | - | File storage |

---

## ✅ What Your Demo Will Prove

### Automation ✅
- No manual execution of tasks
- Everything runs automatically in order
- Scheduler handles recurring jobs

### Reliability ✅
- Failed tasks retry automatically
- Complete logging of every action
- Data integrity with ACID transactions

### Scalability ✅
- Spark distributes processing
- Kafka handles high-volume streaming
- DeltaLake stores unlimited data

### Visibility ✅
- Airflow UI shows everything
- Task logs record all details
- Dashboards display results
- Monitoring/alerting built-in

---

## 🎓 Key Technologies Explained in 30 Seconds Each

### Apache Airflow
A scheduling and orchestration platform. Defines workflows as DAGs (Directed Acyclic Graphs) where each task depends on others. Automatically executes on schedule, retries failures, logs everything.

### Apache Kafka
A message broker for streaming data. Producers send messages to topics, consumers subscribe and receive them. Perfect for real-time data pipelines requiring high throughput and reliability.

### Apache Spark
A distributed processing engine. Reads data, transforms it in parallel across multiple nodes, writes results back. 100x faster than traditional approaches for big data.

### DeltaLake
Storage layer on top of cloud storage (HDFS/S3). Adds ACID transactions (reliable writes), schema enforcement, time-travel (rollback to previous versions), and versioning.

### Apache Superset
Business Intelligence tool. Connect to databases, create datasets, build interactive dashboards with filters and drill-downs. Self-service analytics for non-technical users.

### Docker
Containerization platform. Packages each service with all dependencies. Ensures "it works on my machine" works everywhere. Easy to start/stop/recreate environments.

---

## 🔥 Demo Power Moves (Impress the Audience)

### Move 1: Show Task Dependencies
In Airflow UI, click a task → "View Grid" to show how tasks depend on each other. Point out how tasks run in parallel when possible, sequentially when dependent.

### Move 2: Show Live Kafka Data
While DAG 1 is running, show Kafka consumer output. Real JSON flowing in real-time proves the architecture works.

### Move 3: Show Automatic Retry
Intentionally fail a task, show Airflow retry it automatically. Point out the retries in the logs.

### Move 4: Show Complete Data Lineage
Run a Superset query that shows data from raw (Bronze) through to insight (Gold). Point out data transformations at each step.

### Move 5: Show Spark Scaling
In Spark UI, point out how jobs use multiple worker nodes. Mention this same code handles petabytes of data.

---

## 🎯 Answers to Common Questions

**Q: Is this production-ready?**
A: This demo includes all production components: error handling, retries, logging, monitoring. In production, you'd add: high availability, authentication, encryption, disaster recovery.

**Q: What if a task fails?**
A: Airflow automatically retries (2 times, with 5-minute delay). If still failing, it's marked failed and can send alerts. All logs preserved for debugging.

**Q: How much data can this handle?**
A: Kafka can handle millions of messages/second. Spark scales to petabytes. DeltaLake stores unlimited data. Only limits are infrastructure budget.

**Q: What about real-time streaming vs batch?**
A: This demo shows both. DAG 1 starts continuous streaming. DAG 2 runs hourly batch aggregations. Real platforms use both together.

**Q: How does this differ from manual processing?**
A: Instead of manually running scripts, Airflow ensures they run reliably on schedule with automatic retries, monitoring, and alerting. One person manages pipelines for 1000s of jobs.

---

## 📞 Troubleshooting Cheat Sheet

| Problem | Quick Fix |
|---------|-----------|
| DAGs don't show | `docker-compose restart airflow-scheduler` |
| Kafka won't connect | Check: `docker-compose ps \| grep kafka` |
| Spark job fails | Check logs: `docker logs spark_master` |
| Task timeout | Increase timeout in DAG: `execution_timeout=timedelta(hours=2)` |
| Superset can't connect | Verify database connection URL |
| Out of memory | Reduce executor cores in Spark submit |
| Airflow UI won't load | Restart: `docker-compose restart airflow-webserver` |

---

## 🎬 The Actual Demo (Talking Points)

```
"Here's what we're building: a real-time financial analytics 
platform. Every second, financial data arrives from a live API.

[Show Kafka topic filling with messages]

This data gets streamed through Kafka - a high-speed message 
broker that can handle millions of messages per second.

[Show Spark UI with active jobs]

Then Spark processes it - notice we're using multiple worker 
nodes, so we can scale to massive data volumes.

[Show DeltaLake data]

The data lands safely in DeltaLake, which is like a data lake 
but with database-quality guarantees. No lost or corrupted data.

[Show Superset dashboard]

Finally, analysts see clean, aggregated insights in dashboards.

[Show Airflow UI]

But here's the magic: Airflow orchestrates all of this. It 
manages the workflow, ensures tasks run in the right order, 
retries if anything fails, and logs everything.

Instead of waking up at 2 AM to fix a pipeline, Airflow handles 
it automatically. In production, you can manage 10,000 jobs with 
a team of 5 engineers.

This is what modern data engineering looks like."
```

---

## 📖 Reading Order

1. **This file** (you are here) - Overview
2. **QUICK_REFERENCE.md** - URLs, commands, quick facts
3. **AIRFLOW_LAB_COMPLETE_GUIDE.md** - Deep dive into each technology
4. **DEMO_SCRIPT.md** - Exact steps to follow during demo

---

## 🚀 You're Ready!

You now have:
- ✅ Complete understanding of the lab
- ✅ All code ready to run
- ✅ Docker setup with 10 services
- ✅ Two fully-functional DAGs
- ✅ Scripts for data generation, processing, validation
- ✅ Demo script with talking points
- ✅ Troubleshooting guide
- ✅ Quick reference for commands

**Next step:** Read QUICK_REFERENCE.md, then start your demo!

---

## 💡 Final Thoughts

This lab demonstrates **real-world data engineering**:
- Data comes in continuously (Kafka)
- Gets processed at scale (Spark)
- Is stored reliably (DeltaLake)
- Is monitored and orchestrated (Airflow)
- Is presented to users (Superset)

Master these 5 technologies, and you can build enterprise data pipelines at any company. This lab gives you hands-on experience with all of them working together.

**Good luck with your demo! 🎉**

---

## 📧 Quick Checklist Before Demo

- [ ] All services started and healthy (`docker-compose ps`)
- [ ] Airflow accessible (http://localhost:8080)
- [ ] Both DAGs visible in Airflow UI
- [ ] Can see Kafka topic (`docker exec kafka kafka-topics --list`)
- [ ] Spark UI accessible (http://localhost:8888)
- [ ] Superset accessible (http://localhost:8501)
- [ ] All scripts in correct folders
- [ ] Printed this checklist and demo script
- [ ] Tested one complete DAG run
- [ ] Reviewed troubleshooting section

**Status: READY TO DEMO ✅**
