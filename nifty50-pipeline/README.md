# Nifty 50 Live Pulse — Real-Time Market Data Pipeline

A production-grade, real-time event-driven data pipeline for Nifty 50 stocks demonstrating Kafka, Python, MongoDB, and React skills.

## Architecture

```
[Yahoo Finance / NSE API]
        ↓
[Python Producer Service]  →  [Apache Kafka Topic: nifty50-ticks]
                                        ↓
                          [Python Consumer Service]
                                        ↓
                              [MongoDB Collection]
                                        ↓
                          [FastAPI WebSocket Server]
                                        ↓
                          [React Dashboard (Recharts)]
```

## Tech Stack

- **Data Source**: yfinance (Yahoo Finance) for live/delayed Nifty 50 OHLCV data
- **Message Broker**: Apache Kafka (via confluent-kafka-python)
- **Stream Processing**: Python consumer with pandas for transformations
- **Database**: MongoDB (pymongo) — time-series collection
- **Backend API**: FastAPI with WebSocket support
- **Frontend**: React + TypeScript + Recharts for candlestick charts
- **Containerization**: Docker + docker-compose for entire stack
- **Package Management**: uv (not pip/venv)

## Quick Start

```bash
cd nifty50-pipeline
docker-compose up --build
```

### Access Points

- **Frontend Dashboard**: http://localhost:3000
- **FastAPI Docs**: http://localhost:8000/docs
- **Kafka UI**: http://localhost:8080

## Features

### Market Overview Page
- Nifty 50 index value with live sparkline
- Market breadth bar (advances/unchanged/declines)
- Heat map grid of all 50 stocks
- Top 5 Gainers and Top 5 Losers cards
- Real-time updates via WebSocket every 5 seconds

### Stock Detail Page
- Candlestick chart with OHLCV bars
- Volume bars below candlestick chart
- RSI panel with 30/70 overbought/oversold lines
- MACD panel (MACD line + signal line + histogram)
- Bollinger Bands overlaid on candlestick chart
- Live price ticker
- Key metrics table (Open, High, Low, Close, Volume, VWAP, SMA5, SMA20)

## Components

### Producer Service
- Fetches live data for all 50 Nifty 50 tickers every 5 seconds
- Produces messages to Kafka topic "nifty50-ticks"
- Implements exponential backoff on API failures
- Logs produced message count per batch with latency metrics

### Consumer Service
- Subscribes to "nifty50-ticks" topic
- Computes technical indicators (SMA, RSI, MACD, Bollinger Bands, VWAP)
- Writes enriched tick documents to MongoDB time-series collection
- Publishes processed data to "nifty50-processed" topic
- Implements dead letter queue for failed messages
- Tracks consumer lag

### FastAPI Server
- REST endpoints for tickers, history, indicators, market summary
- WebSocket endpoints for real-time updates
- Connection manager for WebSocket clients

### React Dashboard
- Dark theme with green/red color coding
- Responsive design with Tailwind CSS
- Real-time data visualization with Recharts

## Market Hours Note

Indian markets are open 9:15 AM – 3:30 PM IST weekdays. Outside market hours, the producer fetches the most recent available data and marks it as "delayed/closed" in the UI.

## Screenshots

![Dashboard Screenshot](./screenshot.png)

## License

MIT
