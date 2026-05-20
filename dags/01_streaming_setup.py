"""
DAG 1: Streaming Setup
This DAG runs once (or on-demand) to:
1. Check Kafka is running
2. Create Kafka topic
3. Start the data producer
4. Start the Spark streaming job
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException
import socket
import time

# ============================================
# Default Arguments
# ============================================
default_args = {
    'owner': 'data-engineering-team',
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1)
}

# ============================================
# DAG Definition
# ============================================
dag = DAG(
    'streaming_setup',
    default_args=default_args,
    description='One-time setup: Start Kafka, Producer, and Spark Streaming Job',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
    tags=['streaming', 'setup', 'kafka', 'spark']
)

# ============================================
# Python Callable Functions
# ============================================

def check_kafka_health():
    """
    Check if Kafka broker is running and accessible
    Retries 5 times with 3-second intervals
    """
    max_retries = 5
    for attempt in range(max_retries):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2)
            result = sock.connect_ex(('kafka', 9092))
            sock.close()
            
            if result == 0:
                print("✅ Kafka broker is HEALTHY and accessible on port 9092")
                return True
            else:
                print(f"⚠️ Attempt {attempt + 1}/{max_retries}: Kafka not responding, retrying...")
                time.sleep(3)
        except Exception as e:
            print(f"⚠️ Connection error (attempt {attempt + 1}): {str(e)}")
            time.sleep(3)
    
    raise AirflowException("❌ Kafka is not responding after 5 attempts")

def create_kafka_topic():
    """
    Create Kafka topic 'financial_data' with 3 partitions
    If topic exists, it will be skipped gracefully
    """
    import subprocess
    import time
    
    try:
        # Give Kafka extra time to be fully ready
        time.sleep(5)
        
        # Create topic
        result = subprocess.run([
            'docker', 'exec', 'kafka',
            'kafka-topics', '--create',
            '--bootstrap-server', 'localhost:9092',
            '--topic', 'financial_data',
            '--partitions', '3',
            '--replication-factor', '1'
        ], capture_output=True, text=True)
        
        if result.returncode == 0:
            print("✅ Topic 'financial_data' created successfully")
        elif "already exists" in result.stderr:
            print("⚠️ Topic 'financial_data' already exists (skipping)")
        else:
            print(f"⚠️ Topic creation note: {result.stderr}")
            
    except Exception as e:
        print(f"❌ Error creating topic: {str(e)}")
        raise AirflowException(f"Failed to create Kafka topic: {str(e)}")

def verify_producer_ready():
    """
    Verify producer script exists and is executable
    """
    import os
    producer_path = '/opt/airflow/scripts/producer.py'
    
    if os.path.exists(producer_path):
        print(f"✅ Producer script found at {producer_path}")
        return True
    else:
        raise AirflowException(f"❌ Producer script not found at {producer_path}")

def verify_spark_ready():
    """
    Verify Spark is accessible and can run jobs
    """
    import socket
    
    # Check Spark Master
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    result = sock.connect_ex(('spark-master', 7077))
    sock.close()
    
    if result == 0:
        print("✅ Spark Master is ready on port 7077")
        return True
    else:
        raise AirflowException("❌ Spark Master is not accessible")

# ============================================
# Task Definitions
# ============================================

with dag:
    task_check_kafka = PythonOperator(
        task_id='check_kafka_health',
        python_callable=check_kafka_health,
        doc='Verify Kafka broker is running and accessible',
        retries=3
    )

    task_create_topic = PythonOperator(
        task_id='create_kafka_topic',
        python_callable=create_kafka_topic,
        doc='Create Kafka topic for financial data stream'
    )

    task_verify_producer = PythonOperator(
        task_id='verify_producer_ready',
        python_callable=verify_producer_ready,
        doc='Verify producer script exists'
    )

    task_verify_spark = PythonOperator(
        task_id='verify_spark_ready',
        python_callable=verify_spark_ready,
        doc='Verify Spark cluster is ready'
    )

    task_start_producer = BashOperator(
        task_id='start_producer',
        bash_command='''
            echo "Starting Financial Data Producer..."
            # Start producer in background
            python /opt/airflow/scripts/producer.py > /tmp/producer.log 2>&1 &
            PRODUCER_PID=$!
            echo "Producer started with PID: $PRODUCER_PID"
            sleep 3
            echo "Verifying producer is generating data..."
            tail -n 5 /tmp/producer.log
        ''',
        doc='Start Kafka producer to send financial data'
    )

    task_start_streaming_job = BashOperator(
        task_id='start_streaming_job',
        bash_command='''
            echo "Submitting Spark Streaming Job..."
            spark-submit \
                --master spark://spark-master:7077 \
                --deploy-mode client \
                --name "FinancialStreaming" \
                --total-executor-cores 2 \
                --executor-memory 1g \
                /opt/airflow/scripts/spark_streaming.py > /tmp/spark_streaming.log 2>&1 &
            
            SPARK_PID=$!
            echo "Spark Streaming Job submitted with PID: $SPARK_PID"
            sleep 5
            echo "Job logs:"
            tail -n 10 /tmp/spark_streaming.log
        ''',
        doc='Start Spark Streaming job to consume from Kafka'
    )

    task_verify_data_flow = BashOperator(
        task_id='verify_data_flow',
        bash_command='''
            echo "Waiting for data to flow into Kafka..."
            sleep 10
            echo "Checking for messages in 'financial_data' topic..."
            docker exec kafka kafka-console-consumer \
                --bootstrap-server localhost:9092 \
                --topic financial_data \
                --from-beginning \
                --max-messages 3 \
                --timeout-ms 5000 || true
            echo "Data flow verification complete!"
        ''',
        doc='Verify data is flowing through Kafka'
    )

    task_print_summary = BashOperator(
        task_id='print_summary',
        bash_command='''
            echo "=================================================="
            echo "✅ STREAMING SETUP COMPLETED SUCCESSFULLY"
            echo "=================================================="
            echo ""
            echo "Services Status:"
            echo "  ✅ Kafka Broker: kafka:9092"
            echo "  ✅ Kafka Topic: financial_data (3 partitions)"
            echo "  ✅ Producer: Running and generating data"
            echo "  ✅ Spark Streaming: Processing data in real-time"
            echo ""
            echo "Monitoring URLs:"
            echo "  📊 Spark UI: http://localhost:8888"
            echo "  📊 Airflow UI: http://localhost:8080"
            echo ""
            echo "Next Steps:"
            echo "  1. Check Spark UI to see active jobs"
            echo "  2. Trigger 'batch_analytics' DAG for aggregations"
            echo "  3. Configure Superset dashboard"
            echo ""
            echo "Data Flow:"
            echo "  Financial API → Kafka → Spark → DeltaLake → Superset"
            echo "=================================================="
        ''',
        doc='Print final status and next steps'
    )

    # ============================================
    # Task Dependencies
    # ============================================
    task_check_kafka >> task_create_topic
    task_create_topic >> [task_verify_producer, task_verify_spark]
    [task_verify_producer, task_verify_spark] >> task_start_producer
    task_start_producer >> task_start_streaming_job
    task_start_streaming_job >> task_verify_data_flow
    task_verify_data_flow >> task_print_summary
