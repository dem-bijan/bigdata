#!/usr/bin/env python3
"""
Financial Data Producer
Generates realistic financial market data and sends to Kafka
"""

import json
import random
import time
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ============================================
# Logging Setup
# ============================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============================================
# Configuration
# ============================================
KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']
KAFKA_TOPIC = 'financial_data'
MESSAGE_INTERVAL = 5  # Send data every 5 seconds

# Financial instruments to simulate
SYMBOLS = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']

# Price ranges for different stocks
PRICE_RANGES = {
    'AAPL': (150, 200),
    'GOOGL': (100, 150),
    'MSFT': (300, 350),
    'AMZN': (130, 180),
    'TSLA': (250, 300)
}

# ============================================
# Producer Class
# ============================================
class FinancialDataProducer:
    def __init__(self):
        """Initialize Kafka producer with error handling"""
        self.producer = None
        self.message_count = 0
        self.error_count = 0
        self.start_time = None
        self._connect()
    
    def _connect(self):
        """Connect to Kafka broker with retries"""
        max_retries = 5
        retry_count = 0
        
        while retry_count < max_retries:
            try:
                logger.info(f"Attempting to connect to Kafka (attempt {retry_count + 1}/{max_retries})...")
                
                self.producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3,
                    request_timeout_ms=30000
                )
                
                logger.info("✅ Connected to Kafka successfully!")
                return
                
            except Exception as e:
                retry_count += 1
                logger.warning(f"⚠️ Connection failed: {str(e)}")
                if retry_count < max_retries:
                    wait_time = 5 * retry_count  # Exponential backoff
                    logger.info(f"Retrying in {wait_time} seconds...")
                    time.sleep(wait_time)
        
        logger.error("❌ Failed to connect to Kafka after all retries")
        raise Exception("Cannot connect to Kafka broker")
    
    def generate_market_data(self):
        """Generate realistic financial market data"""
        symbol = random.choice(SYMBOLS)
        price_range = PRICE_RANGES[symbol]
        
        # Generate price with some realistic variation
        base_price = random.uniform(price_range[0], price_range[1])
        price = round(base_price, 2)
        
        # Volume in hundreds
        volume = random.randint(1000, 50000)
        
        # Bid-ask spread (typically 0.01 to 0.5 for stocks)
        bid_ask_spread = round(random.uniform(0.01, 0.5), 2)
        
        # Additional market indicators
        data = {
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'symbol': symbol,
            'price': price,
            'volume': volume,
            'bid_ask_spread': bid_ask_spread,
            'prev_close': round(price * random.uniform(0.98, 1.02), 2),
            'open': round(price * random.uniform(0.99, 1.01), 2),
            'high': round(price * random.uniform(1.00, 1.05), 2),
            'low': round(price * random.uniform(0.95, 1.00), 2),
            'pe_ratio': round(random.uniform(15, 40), 2),
            'market_cap': f'{random.randint(100, 3000)}B'
        }
        
        return data
    
    def send_message(self, data):
        """Send message to Kafka with error handling"""
        try:
            future = self.producer.send(KAFKA_TOPIC, value=data)
            
            # Wait for send to complete
            record_metadata = future.get(timeout=10)
            
            self.message_count += 1
            
            logger.info(
                f"✅ Message #{self.message_count} sent to topic '{KAFKA_TOPIC}' | "
                f"Symbol: {data['symbol']} | "
                f"Price: ${data['price']} | "
                f"Volume: {data['volume']} | "
                f"Partition: {record_metadata.partition} | "
                f"Offset: {record_metadata.offset}"
            )
            
        except KafkaError as e:
            self.error_count += 1
            logger.error(f"❌ Failed to send message (Error #{self.error_count}): {str(e)}")
        
        except Exception as e:
            self.error_count += 1
            logger.error(f"❌ Unexpected error: {str(e)}")
    
    def print_stats(self):
        """Print producer statistics"""
        elapsed_time = time.time() - self.start_time
        rate = self.message_count / elapsed_time if elapsed_time > 0 else 0
        
        logger.info(
            f"\n{'='*60}\n"
            f"PRODUCER STATISTICS\n"
            f"{'='*60}\n"
            f"Total Messages Sent: {self.message_count}\n"
            f"Errors: {self.error_count}\n"
            f"Elapsed Time: {elapsed_time:.2f} seconds\n"
            f"Message Rate: {rate:.2f} messages/second\n"
            f"Success Rate: {(self.message_count / (self.message_count + self.error_count) * 100):.1f}%\n"
            f"{'='*60}\n"
        )
    
    def run(self):
        """Main producer loop"""
        self.start_time = time.time()
        logger.info("🚀 Starting Financial Data Producer...")
        logger.info(f"Kafka Topic: {KAFKA_TOPIC}")
        logger.info(f"Message Interval: {MESSAGE_INTERVAL} seconds")
        logger.info(f"Symbols: {', '.join(SYMBOLS)}")
        logger.info("Press Ctrl+C to stop\n")
        
        try:
            while True:
                # Generate and send data
                market_data = self.generate_market_data()
                self.send_message(market_data)
                
                # Print statistics every 10 messages
                if self.message_count % 10 == 0:
                    self.print_stats()
                
                # Wait before sending next message
                time.sleep(MESSAGE_INTERVAL)
        
        except KeyboardInterrupt:
            logger.info("\n⏹️ Producer stopped by user")
            self.print_stats()
        
        except Exception as e:
            logger.error(f"❌ Fatal error: {str(e)}")
        
        finally:
            if self.producer:
                self.producer.flush()
                self.producer.close()
                logger.info("✅ Kafka connection closed")

# ============================================
# Main Entry Point
# ============================================
if __name__ == '__main__':
    try:
        producer = FinancialDataProducer()
        producer.run()
    
    except Exception as e:
        logger.error(f"Failed to start producer: {str(e)}")
        exit(1)
