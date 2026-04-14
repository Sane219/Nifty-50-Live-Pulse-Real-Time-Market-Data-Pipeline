"""
Nifty 50 Kafka Consumer and Stream Processor

Consumes tick data from Kafka, computes technical indicators using pandas,
stores in MongoDB time-series collection, and publishes to processed topic.
"""

import json
import time
from collections import deque
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import pandas as pd
from confluent_kafka import Consumer, Producer, TopicPartition, KafkaError
from loguru import logger
from pymongo import MongoClient, ASCENDING


# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
INPUT_TOPIC = "nifty50-ticks"
OUTPUT_TOPIC = "nifty50-processed"
DLQ_TOPIC = "nifty50-dlq"
CONSUMER_GROUP = "nifty50-processors"

# MongoDB configuration
MONGO_URI = "mongodb://mongo:27017"
MONGO_DB = "nifty50_db"
MONGO_TICKS_COLLECTION = "ticks"
MONGO_SUMMARY_COLLECTION = "summary"

# Rolling window size for indicator computation
ROLLING_WINDOW_SIZE = 50


class TechnicalIndicators:
    """Compute technical indicators using pandas."""
    
    @staticmethod
    def compute_sma(series: pd.Series, period: int) -> pd.Series:
        """Simple Moving Average."""
        return series.rolling(window=period).mean()
    
    @staticmethod
    def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
        """Relative Strength Index."""
        delta = series.diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=period).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=period).mean()
        
        rs = gain / loss.replace(0, np.nan)
        rsi = 100 - (100 / (1 + rs))
        return rsi.fillna(50)
    
    @staticmethod
    def compute_macd(series: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> tuple:
        """MACD with signal line and histogram."""
        ema_fast = series.ewm(span=fast, adjust=False).mean()
        ema_slow = series.ewm(span=slow, adjust=False).mean()
        macd_line = ema_fast - ema_slow
        signal_line = macd_line.ewm(span=signal, adjust=False).mean()
        histogram = macd_line - signal_line
        return macd_line, signal_line, histogram
    
    @staticmethod
    def compute_bollinger_bands(series: pd.Series, period: int = 20, std_dev: float = 2.0) -> tuple:
        """Bollinger Bands with upper, middle, lower bands."""
        middle = series.rolling(window=period).mean()
        std = series.rolling(window=period).std()
        upper = middle + (std * std_dev)
        lower = middle - (std * std_dev)
        return upper, middle, lower
    
    @staticmethod
    def compute_vwap(high: pd.Series, low: pd.Series, close: pd.Series, volume: pd.Series) -> pd.Series:
        """Volume Weighted Average Price."""
        typical_price = (high + low + close) / 3
        vwap = (typical_price * volume).cumsum() / volume.cumsum()
        return vwap


class TickerWindowManager:
    """Maintains rolling windows of tick data per ticker for indicator computation."""
    
    def __init__(self, max_size: int = ROLLING_WINDOW_SIZE):
        self.windows: dict[str, deque] = {}
        self.max_size = max_size
    
    def add_tick(self, ticker: str, tick_data: dict) -> pd.DataFrame:
        """Add a tick and return the current window as DataFrame."""
        if ticker not in self.windows:
            self.windows[ticker] = deque(maxlen=self.max_size)
        
        self.windows[ticker].append(tick_data)
        
        # Convert to DataFrame for indicator computation
        df = pd.DataFrame(list(self.windows[ticker]))
        return df


class StreamProcessor:
    """Main stream processing logic."""
    
    def __init__(self):
        self.window_manager = TickerWindowManager()
        self.indicators = TechnicalIndicators()
        self.mongo_client = None
        self.db = None
        self.producer = None
        
    def connect_mongodb(self):
        """Connect to MongoDB and ensure collections exist."""
        logger.info("Connecting to MongoDB...")
        self.mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        self.db = self.mongo_client[MONGO_DB]
        
        # Create time-series collection for ticks
        try:
            self.db.create_collection(
                MONGO_TICKS_COLLECTION,
                timeseries={
                    "timeField": "timestamp",
                    "metaField": "ticker",
                    "granularity": "seconds"
                }
            )
            logger.info(f"Created time-series collection: {MONGO_TICKS_COLLECTION}")
        except Exception as e:
            if "already exists" in str(e):
                logger.info(f"Collection {MONGO_TICKS_COLLECTION} already exists")
            else:
                raise
        
        # Create index on timestamp for efficient queries
        self.db[MONGO_TICKS_COLLECTION].create_index([("timestamp", ASCENDING)])
        self.db[MONGO_TICKS_COLLECTION].create_index([("ticker", ASCENDING), ("timestamp", ASCENDING)])
        
        # Create summary collection for latest snapshots
        self.db[MONGO_SUMMARY_COLLECTION].create_index([("ticker", ASCENDING)], unique=True)
        
        logger.info("MongoDB connection established")
    
    def create_producer(self):
        """Create Kafka producer for output and DLQ."""
        config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'nifty50-consumer',
            'acks': 'all',
        }
        self.producer = Producer(config)
        logger.info("Kafka producer created")
    
    def compute_indicators(self, df: pd.DataFrame) -> dict:
        """Compute all technical indicators for a ticker's data."""
        if len(df) < 2:
            return {}
        
        close_series = df['close']
        high_series = df['high']
        low_series = df['low']
        volume_series = df['volume']
        
        # SMA
        sma_5 = self.indicators.compute_sma(close_series, 5)
        sma_20 = self.indicators.compute_sma(close_series, 20)
        
        # RSI
        rsi = self.indicators.compute_rsi(close_series, 14)
        
        # MACD
        macd_line, signal_line, macd_hist = self.indicators.compute_macd(close_series)
        
        # Bollinger Bands
        bb_upper, bb_middle, bb_lower = self.indicators.compute_bollinger_bands(close_series)
        
        # VWAP
        vwap = self.indicators.compute_vwap(high_series, low_series, close_series, volume_series)
        
        # Get latest values
        latest_idx = len(df) - 1
        
        return {
            'sma_5': round(float(sma_5.iloc[latest_idx]), 2) if not pd.isna(sma_5.iloc[latest_idx]) else None,
            'sma_20': round(float(sma_20.iloc[latest_idx]), 2) if not pd.isna(sma_20.iloc[latest_idx]) else None,
            'rsi': round(float(rsi.iloc[latest_idx]), 2) if not pd.isna(rsi.iloc[latest_idx]) else 50.0,
            'macd': round(float(macd_line.iloc[latest_idx]), 4) if not pd.isna(macd_line.iloc[latest_idx]) else None,
            'macd_signal': round(float(signal_line.iloc[latest_idx]), 4) if not pd.isna(signal_line.iloc[latest_idx]) else None,
            'macd_histogram': round(float(macd_hist.iloc[latest_idx]), 4) if not pd.isna(macd_hist.iloc[latest_idx]) else None,
            'bb_upper': round(float(bb_upper.iloc[latest_idx]), 2) if not pd.isna(bb_upper.iloc[latest_idx]) else None,
            'bb_middle': round(float(bb_middle.iloc[latest_idx]), 2) if not pd.isna(bb_middle.iloc[latest_idx]) else None,
            'bb_lower': round(float(bb_lower.iloc[latest_idx]), 2) if not pd.isna(bb_lower.iloc[latest_idx]) else None,
            'vwap': round(float(vwap.iloc[latest_idx]), 2) if not pd.isna(vwap.iloc[latest_idx]) else None,
        }
    
    def process_tick(self, tick_data: dict) -> Optional[dict]:
        """Process a single tick message."""
        ticker = tick_data.get('ticker')
        
        if not ticker:
            logger.warning("Received tick without ticker field")
            return None
        
        # Add to rolling window
        df = self.window_manager.add_tick(ticker, tick_data)
        
        # Compute indicators
        indicators = self.compute_indicators(df)
        
        # Create enriched document
        enriched_tick = {
            **tick_data,
            'timestamp': datetime.fromisoformat(tick_data['timestamp'].replace('Z', '+00:00')),
            'indicators': indicators,
            'processed_at': datetime.now(timezone.utc),
            'window_size': len(df),
        }
        
        return enriched_tick
    
    def store_tick(self, enriched_tick: dict):
        """Store enriched tick in MongoDB."""
        self.db[MONGO_TICKS_COLLECTION].insert_one(enriched_tick)
        
        # Update summary collection with latest snapshot
        ticker = enriched_tick['ticker']
        self.db[MONGO_SUMMARY_COLLECTION].update_one(
            {'ticker': ticker},
            {'$set': enriched_tick},
            upsert=True
        )
    
    def publish_processed(self, enriched_tick: dict):
        """Publish processed tick to output Kafka topic."""
        # Convert datetime to ISO format for JSON serialization
        tick_copy = enriched_tick.copy()
        if isinstance(tick_copy.get('timestamp'), datetime):
            tick_copy['timestamp'] = tick_copy['timestamp'].isoformat()
        if isinstance(tick_copy.get('processed_at'), datetime):
            tick_copy['processed_at'] = tick_copy['processed_at'].isoformat()
        
        message = json.dumps(tick_copy).encode('utf-8')
        self.producer.produce(topic=OUTPUT_TOPIC, value=message)
        self.producer.flush(timeout=5)
    
    def publish_to_dlq(self, original_message: dict, error: str):
        """Publish failed message to dead letter queue."""
        dlq_message = {
            'original_message': original_message,
            'error': error,
            'failed_at': datetime.now(timezone.utc).isoformat(),
        }
        message = json.dumps(dlq_message).encode('utf-8')
        self.producer.produce(topic=DLQ_TOPIC, value=message)
        self.producer.flush(timeout=5)
        logger.warning(f"Message sent to DLQ: {error}")


def main():
    """Main consumer loop."""
    logger.info("Starting Nifty 50 Kafka Consumer...")
    logger.info(f"Input topic: {INPUT_TOPIC}")
    logger.info(f"Output topic: {OUTPUT_TOPIC}")
    logger.info(f"DLQ topic: {DLQ_TOPIC}")
    logger.info(f"Consumer group: {CONSUMER_GROUP}")
    
    processor = StreamProcessor()
    
    # Connect to MongoDB
    processor.connect_mongodb()
    
    # Create producer for output
    processor.create_producer()
    
    # Configure consumer
    consumer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': CONSUMER_GROUP,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 1000,
    }
    
    consumer = Consumer(consumer_config)
    consumer.subscribe([INPUT_TOPIC])
    
    logger.info("Consumer subscribed, waiting for messages...")
    
    # Track metrics
    message_count = 0
    error_count = 0
    last_lag_check = time.time()
    
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Consumer error: {msg.error()}")
                error_count += 1
                continue
            
            try:
                # Parse message
                tick_data = json.loads(msg.value().decode('utf-8'))
                
                # Process tick
                enriched_tick = processor.process_tick(tick_data)
                
                if enriched_tick:
                    # Store in MongoDB
                    processor.store_tick(enriched_tick)
                    
                    # Publish to output topic
                    processor.publish_processed(enriched_tick)
                    
                    message_count += 1
                    
                    if message_count % 100 == 0:
                        logger.info(f"Processed {message_count} messages, {error_count} errors")
                
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                error_count += 1
                
                # Send to DLQ
                try:
                    original = json.loads(msg.value().decode('utf-8'))
                    processor.publish_to_dlq(original, str(e))
                except Exception:
                    pass
            
            # Check and log consumer lag every 30 seconds
            current_time = time.time()
            if current_time - last_lag_check >= 30:
                # Get consumer lag
                lag_total = 0
                for partition in range(3):  # Assuming 3 partitions
                    try:
                        committed = consumer.committed([TopicPartition(INPUT_TOPIC, partition)])
                        if committed and committed[0].offset != -1001:
                            watermarks = consumer.get_watermark_offsets(TopicPartition(INPUT_TOPIC, partition))
                            if watermarks:
                                lag = watermarks[1] - committed[0].offset
                                lag_total += max(0, lag)
                    except Exception:
                        pass
                
                logger.info(f"Consumer lag: ~{lag_total} messages")
                last_lag_check = current_time
    
    except KeyboardInterrupt:
        logger.info("Shutting down consumer...")
    finally:
        consumer.close()
        if processor.mongo_client:
            processor.mongo_client.close()
        logger.info(f"Final stats: {message_count} processed, {error_count} errors")


if __name__ == "__main__":
    main()
