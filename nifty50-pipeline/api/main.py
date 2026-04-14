"""
Nifty 50 FastAPI WebSocket Server

Provides REST endpoints and WebSocket streams for real-time market data.
Consumes from Kafka processed topic and serves data from MongoDB.
"""

import asyncio
import json
from datetime import datetime, timezone, timedelta
from typing import Dict, Set, Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from pymongo import MongoClient, ASCENDING
from confluent_kafka import Consumer, TopicPartition
from pydantic import BaseModel


# Configuration
MONGO_URI = "mongodb://mongo:27017"
MONGO_DB = "nifty50_db"
MONGO_TICKS_COLLECTION = "ticks"
MONGO_SUMMARY_COLLECTION = "summary"

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "nifty50-processed"
CONSUMER_GROUP = "nifty50-api-ws"

# Nifty 50 tickers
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


class ConnectionManager:
    """Manages WebSocket connections."""
    
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self.ticker_subscriptions: Dict[str, Set[WebSocket]] = {}
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info(f"Client connected. Total: {len(self.active_connections)}")
    
    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)
        # Remove from all ticker subscriptions
        for ticker, clients in self.ticker_subscriptions.items():
            clients.discard(websocket)
        logger.info(f"Client disconnected. Total: {len(self.active_connections)}")
    
    async def broadcast(self, message: dict):
        """Broadcast to all connected clients."""
        if not self.active_connections:
            return
        
        message_str = json.dumps(message)
        disconnected = set()
        
        for connection in self.active_connections:
            try:
                await connection.send_text(message_str)
            except Exception:
                disconnected.add(connection)
        
        # Clean up disconnected clients
        for conn in disconnected:
            self.disconnect(conn)
    
    async def send_to_ticker_subscribers(self, ticker: str, message: dict):
        """Send message to clients subscribed to a specific ticker."""
        if ticker not in self.ticker_subscriptions:
            return
        
        message_str = json.dumps(message)
        disconnected = set()
        
        for connection in self.ticker_subscriptions[ticker]:
            try:
                await connection.send_text(message_str)
            except Exception:
                disconnected.add(connection)
        
        for conn in disconnected:
            self.disconnect(conn)
    
    def subscribe_to_ticker(self, websocket: WebSocket, ticker: str):
        """Subscribe a client to a specific ticker."""
        if ticker not in self.ticker_subscriptions:
            self.ticker_subscriptions[ticker] = set()
        self.ticker_subscriptions[ticker].add(websocket)
        logger.info(f"Client subscribed to {ticker}. Subscribers: {len(self.ticker_subscriptions[ticker])}")
    
    def unsubscribe_from_ticker(self, websocket: WebSocket, ticker: str):
        """Unsubscribe a client from a specific ticker."""
        if ticker in self.ticker_subscriptions:
            self.ticker_subscriptions[ticker].discard(websocket)


# Global instances
manager = ConnectionManager()
mongo_client: Optional[MongoClient] = None
db = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    global mongo_client, db
    
    # Startup
    logger.info("Connecting to MongoDB...")
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = mongo_client[MONGO_DB]
    logger.info("MongoDB connected")
    
    yield
    
    # Shutdown
    if mongo_client:
        mongo_client.close()
    logger.info("MongoDB connection closed")


app = FastAPI(title="Nifty 50 Live Pulse API", lifespan=lifespan)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Response models
class TickerSummary(BaseModel):
    ticker: str
    price: float
    change_pct: float
    is_delayed: bool = False


class MarketSummary(BaseModel):
    advances: int
    declines: int
    unchanged: int
    top_gainers: list
    top_losers: list
    most_active: list


@app.get("/api/tickers")
async def get_tickers():
    """Get all tickers with latest price and change%."""
    summaries = []
    
    for doc in db[MONGO_SUMMARY_COLLECTION].find({}):
        summary = {
            "ticker": doc["ticker"],
            "price": doc.get("close", 0),
            "change_pct": doc.get("change_pct", 0),
            "is_delayed": doc.get("is_delayed", False),
        }
        summaries.append(summary)
    
    # Include tickers without data yet
    existing_tickers = {s["ticker"] for s in summaries}
    for ticker in NIFTY_50_TICKERS:
        if ticker not in existing_tickers:
            summaries.append({
                "ticker": ticker,
                "price": 0,
                "change_pct": 0,
                "is_delayed": True,
            })
    
    return {"tickers": summaries, "count": len(summaries)}


@app.get("/api/ticker/{symbol}/history")
async def get_ticker_history(
    symbol: str,
    interval: str = Query(default="1m", regex="^(1m|5m|1h)$")
):
    """Get OHLCV history for a ticker from MongoDB."""
    # Map interval to time range
    interval_map = {
        "1m": timedelta(minutes=1),
        "5m": timedelta(minutes=5),
        "1h": timedelta(hours=1),
    }
    
    # Get last 100 candles worth of data
    now = datetime.now(timezone.utc)
    if interval == "1m":
        start_time = now - timedelta(minutes=100)
    elif interval == "5m":
        start_time = now - timedelta(hours=8)
    else:  # 1h
        start_time = now - timedelta(days=5)
    
    cursor = db[MONGO_TICKS_COLLECTION].find(
        {
            "ticker": symbol.upper() if not symbol.endswith(".NS") else symbol,
            "timestamp": {"$gte": start_time}
        }
    ).sort("timestamp", ASCENDING).limit(100)
    
    history = []
    for doc in cursor:
        candle = {
            "timestamp": doc["timestamp"].isoformat() if isinstance(doc["timestamp"], datetime) else doc["timestamp"],
            "open": doc.get("open", 0),
            "high": doc.get("high", 0),
            "low": doc.get("low", 0),
            "close": doc.get("close", 0),
            "volume": doc.get("volume", 0),
        }
        history.append(candle)
    
    return {"symbol": symbol, "interval": interval, "candles": history, "count": len(history)}


@app.get("/api/ticker/{symbol}/indicators")
async def get_ticker_indicators(symbol: str):
    """Get latest computed indicators for a ticker."""
    doc = db[MONGO_SUMMARY_COLLECTION].find_one(
        {"ticker": symbol.upper() if not symbol.endswith(".NS") else symbol}
    )
    
    if not doc:
        raise HTTPException(status_code=404, detail="Ticker not found")
    
    indicators = doc.get("indicators", {})
    
    return {
        "ticker": symbol,
        "indicators": indicators,
        "timestamp": doc.get("timestamp"),
    }


@app.get("/api/market/summary")
async def get_market_summary():
    """Get market breadth, top gainers, losers, and most active."""
    # Get all summaries
    cursor = db[MONGO_SUMMARY_COLLECTION].find({})
    
    tickers_data = []
    for doc in cursor:
        tickers_data.append({
            "ticker": doc["ticker"],
            "price": doc.get("close", 0),
            "change_pct": doc.get("change_pct", 0),
            "volume": doc.get("volume", 0),
        })
    
    # Calculate breadth
    advances = sum(1 for t in tickers_data if t["change_pct"] > 0)
    declines = sum(1 for t in tickers_data if t["change_pct"] < 0)
    unchanged = sum(1 for t in tickers_data if t["change_pct"] == 0)
    
    # Top 5 gainers
    sorted_by_gain = sorted(tickers_data, key=lambda x: x["change_pct"], reverse=True)
    top_gainers = [{"ticker": t["ticker"], "change_pct": t["change_pct"], "price": t["price"]} 
                   for t in sorted_by_gain[:5] if t["change_pct"] > 0]
    
    # Top 5 losers
    sorted_by_loss = sorted(tickers_data, key=lambda x: x["change_pct"])
    top_losers = [{"ticker": t["ticker"], "change_pct": t["change_pct"], "price": t["price"]} 
                  for t in sorted_by_loss[:5] if t["change_pct"] < 0]
    
    # Most active by volume
    sorted_by_volume = sorted(tickers_data, key=lambda x: x["volume"], reverse=True)
    most_active = [{"ticker": t["ticker"], "volume": t["volume"], "price": t["price"]} 
                   for t in sorted_by_volume[:5]]
    
    return {
        "breadth": {
            "advances": advances,
            "declines": declines,
            "unchanged": unchanged,
            "total": len(tickers_data),
        },
        "top_gainers": top_gainers,
        "top_losers": top_losers,
        "most_active": most_active,
    }


@app.websocket("/ws/live")
async def websocket_live(websocket: WebSocket):
    """WebSocket endpoint for live tick updates (all tickers)."""
    await manager.connect(websocket)
    
    try:
        while True:
            # Keep connection alive, receive messages if any
            data = await websocket.receive_text()
            # Optionally handle subscription messages
            try:
                msg = json.loads(data)
                if msg.get("type") == "subscribe":
                    ticker = msg.get("ticker")
                    if ticker:
                        manager.subscribe_to_ticker(websocket, ticker)
            except json.JSONDecodeError:
                pass
    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.websocket("/ws/ticker/{symbol}")
async def websocket_ticker(websocket: WebSocket, symbol: str):
    """WebSocket endpoint for specific ticker updates."""
    await manager.connect(websocket)
    manager.subscribe_to_ticker(websocket, symbol)
    
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.unsubscribe_from_ticker(websocket, symbol)
        manager.disconnect(websocket)


# Background task to consume from Kafka and broadcast
async def kafka_consumer_task():
    """Consume from Kafka processed topic and broadcast to WebSocket clients."""
    config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': CONSUMER_GROUP,
        'auto.offset.reset': 'latest',
        'enable.auto.commit': True,
    }
    
    consumer = Consumer(config)
    consumer.subscribe([KAFKA_TOPIC])
    
    logger.info("Kafka consumer started for WebSocket broadcasting")
    
    while True:
        try:
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                await asyncio.sleep(0.1)
                continue
            
            if msg.error():
                continue
            
            try:
                tick_data = json.loads(msg.value().decode('utf-8'))
                ticker = tick_data.get("ticker")
                
                # Broadcast to all clients
                await manager.broadcast({
                    "type": "tick",
                    "data": tick_data,
                })
                
                # Also send to ticker-specific subscribers
                if ticker:
                    await manager.send_to_ticker_subscribers(ticker, {
                        "type": "ticker_tick",
                        "ticker": ticker,
                        "data": tick_data,
                    })
                    
            except Exception as e:
                logger.error(f"Error processing Kafka message: {e}")
                
        except Exception as e:
            logger.error(f"Kafka consumer error: {e}")
            await asyncio.sleep(5)


@app.on_event("startup")
async def start_kafka_consumer():
    """Start background Kafka consumer task."""
    asyncio.create_task(kafka_consumer_task())


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
