"""
Nifty 50 Kafka Producer Service

Fetches live/delayed stock data from Yahoo Finance and produces messages to Kafka.
Implements exponential backoff on API failures and logs metrics.
"""

import json
import time
from datetime import datetime, timezone
from collections import deque
from typing import Optional

import yfinance as yf
from confluent_kafka import Producer, KafkaError
from loguru import logger
from pydantic import BaseModel


# Nifty 50 tickers with .NS suffix for NSE
NIFTY_50_TICKERS = [
    "RELIANCE.NS", "TCS.NS", "HDFCBANK.NS", "INFY.NS", "ICICIBANK.NS", 
    "HINDUNILVR.NS", "ITC.NS", "SBIN.NS", "BHARTIARTL.NS", "KOTAKBANK.NS", 
    "LT.NS", "AXISBANK.NS", "ASIANPAINT.NS", "MARUTI.NS", "HCLTECH.NS", 
    "SUNPHARMA.NS", "TITAN.NS", "BAJFINANCE.NS", "WIPRO.NS", "ULTRACEMCO.NS", 
    "NESTLEIND.NS", "POWERGRID.NS", "NTPC.NS", "TECHM.NS", "ONGC.NS", 
    "JSWSTEEL.NS", "ADANIENT.NS", "ADANIPORTS.NS", "TATAMOTORS.NS", "TATASTEEL.NS", 
    "BAJAJFINSV.NS", "DRREDDY.NS", "CIPLA.NS", "DIVISLAB.NS", "EICHERMOT.NS", 
    "HEROMOTOCO.NS", "GRASIM.NS", "BPCL.NS", "COALINDIA.NS", "APOLLOHOSP.NS", 
    "TATACONSUM.NS", "HINDALCO.NS", "BRITANNIA.NS", "INDUSINDBK.NS", "SBILIFE.NS", 
    "HDFCLIFE.NS", "BAJAJ-AUTO.NS", "M&M.NS", "UPL.NS", "SHREECEM.NS"
]

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "nifty50-ticks"
FETCH_INTERVAL_SECONDS = 5
MAX_BACKOFF_SECONDS = 60


class TickData(BaseModel):
    """Schema for tick data produced to Kafka."""
    ticker: str
    timestamp: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    change_pct: float
    vwap: float
    is_delayed: bool = False


class DeliveryCallback:
    """Kafka message delivery callback for tracking success/failure."""
    
    def __init__(self):
        self.success_count = 0
        self.failure_count = 0
    
    def __call__(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
            self.failure_count += 1
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}]")
            self.success_count += 1


def create_producer() -> Producer:
    """Create and configure Kafka producer."""
    config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'nifty50-producer',
        'acks': 'all',
        'retries': 3,
        'retry.backoff.ms': 100,
        'linger.ms': 10,
        'compression.type': 'snappy',
    }
    producer = Producer(config)
    producer.callback = DeliveryCallback()
    return producer


def fetch_ticker_data(ticker: str) -> Optional[dict]:
    """
    Fetch OHLCV data for a single ticker from Yahoo Finance.
    Returns dict with OHLCV data or None on failure.
    """
    try:
        stock = yf.Ticker(ticker)
        # Get the most recent data point (1 day interval for reliability)
        hist = stock.history(period="1d", interval="1m")
        
        if hist.empty:
            logger.warning(f"No data available for {ticker}")
            return None
        
        # Get the latest row
        latest = hist.iloc[-1]
        
        # Calculate VWAP
        typical_price = (latest['High'] + latest['Low'] + latest['Close']) / 3
        vwap = (typical_price * latest['Volume']) / latest['Volume'] if latest['Volume'] > 0 else latest['Close']
        
        # Calculate change percentage (vs previous close)
        prev_close = stock.info.get('previousClose', latest['Open'])
        change_pct = ((latest['Close'] - prev_close) / prev_close * 100) if prev_close else 0.0
        
        return {
            'open': round(float(latest['Open']), 2),
            'high': round(float(latest['High']), 2),
            'low': round(float(latest['Low']), 2),
            'close': round(float(latest['Close']), 2),
            'volume': int(latest['Volume']),
            'change_pct': round(change_pct, 2),
            'vwap': round(vwap, 2),
        }
    except Exception as e:
        logger.error(f"Error fetching data for {ticker}: {e}")
        return None


def check_market_status() -> tuple[bool, str]:
    """
    Check if Indian market is currently open.
    Returns (is_open, status_message).
    Indian market: Mon-Fri, 9:15 AM - 3:30 PM IST
    """
    now_utc = datetime.now(timezone.utc)
    ist_offset = 5.5 * 3600  # IST is UTC+5:30
    now_ist_timestamp = now_utc.timestamp() + ist_offset
    now_ist = datetime.fromtimestamp(now_ist_timestamp, tz=timezone.utc)
    
    # Check if weekend
    if now_ist.weekday() >= 5:
        return False, "Market Closed (Weekend)"
    
    # Check market hours (9:15 AM to 3:30 PM IST)
    current_time = now_ist.hour * 60 + now_ist.minute
    market_open = 9 * 60 + 15  # 9:15 AM
    market_close = 15 * 60 + 30  # 3:30 PM
    
    if market_open <= current_time <= market_close:
        return True, "Market Open"
    else:
        return False, "Market Closed (Outside Hours)"


def produce_batch(producer: Producer, ticks: list[dict], callback: DeliveryCallback):
    """Produce a batch of tick messages to Kafka."""
    for tick in ticks:
        message = json.dumps(tick).encode('utf-8')
        producer.produce(
            topic=KAFKA_TOPIC,
            value=message,
            callback=lambda err, msg, t=tick['ticker']: callback(err, msg)
        )
    
    # Flush to ensure all messages are sent
    producer.flush(timeout=10)


def main():
    """Main producer loop."""
    logger.info("Starting Nifty 50 Kafka Producer...")
    logger.info(f"Target Kafka brokers: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Topic: {KAFKA_TOPIC}")
    logger.info(f"Tickers: {len(NIFTY_50_TICKERS)} stocks")
    
    producer = create_producer()
    backoff_seconds = 1
    consecutive_failures = 0
    
    # Track latency metrics
    latency_history = deque(maxlen=100)
    message_count_total = 0
    
    while True:
        try:
            start_time = time.time()
            
            # Check market status
            is_market_open, status_msg = check_market_status()
            logger.info(f"Market Status: {status_msg}")
            
            # Fetch data for all tickers
            ticks_to_produce = []
            successful_fetches = 0
            
            for ticker in NIFTY_50_TICKERS:
                data = fetch_ticker_data(ticker)
                
                if data:
                    tick_doc = TickData(
                        ticker=ticker,
                        timestamp=datetime.now(timezone.utc).isoformat(),
                        **data,
                        is_delayed=not is_market_open
                    )
                    ticks_to_produce.append(tick_doc.model_dump())
                    successful_fetches += 1
                else:
                    logger.warning(f"Skipping {ticker} due to fetch failure")
            
            # Produce to Kafka
            if ticks_to_produce:
                produce_batch(producer, ticks_to_produce, producer.callback)
                message_count_total += len(ticks_to_produce)
                consecutive_failures = 0
                backoff_seconds = 1  # Reset backoff on success
                
                elapsed = time.time() - start_time
                latency_history.append(elapsed)
                avg_latency = sum(latency_history) / len(latency_history)
                
                logger.info(
                    f"Batch complete: {successful_fetches}/{len(NIFTY_50_TICKERS)} tickers, "
                    f"{len(ticks_to_produce)} messages produced, "
                    f"elapsed={elapsed:.2f}s, avg_latency={avg_latency:.2f}s, "
                    f"total_messages={message_count_total}"
                )
            else:
                logger.warning("No data fetched for any ticker")
                consecutive_failures += 1
            
        except Exception as e:
            logger.error(f"Producer error: {e}")
            consecutive_failures += 1
            
            # Exponential backoff
            backoff_seconds = min(backoff_seconds * 2, MAX_BACKOFF_SECONDS)
            logger.info(f"Backing off for {backoff_seconds} seconds...")
            time.sleep(backoff_seconds)
            continue
        
        # Wait until next fetch interval
        sleep_duration = max(0, FETCH_INTERVAL_SECONDS - (time.time() - start_time))
        if sleep_duration > 0:
            time.sleep(sleep_duration)


if __name__ == "__main__":
    main()
