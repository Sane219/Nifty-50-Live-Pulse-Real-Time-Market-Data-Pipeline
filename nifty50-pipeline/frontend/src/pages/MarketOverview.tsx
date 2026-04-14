import React, { useState, useEffect, useCallback } from 'react'
import { useNavigate } from 'react-router-dom'
import { TrendingUp, TrendingDown, Activity, Clock } from 'lucide-react'
import HeatMap from '../components/HeatMap'

const NIFTY_50_TICKERS = [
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

interface TickerData {
  ticker: string
  price: number
  change_pct: number
  is_delayed?: boolean
}

interface MarketSummary {
  breadth: { advances: number; declines: number; unchanged: number; total: number }
  top_gainers: Array<{ ticker: string; change_pct: number; price: number }>
  top_losers: Array<{ ticker: string; change_pct: number; price: number }>
  most_active: Array<{ ticker: string; volume: number; price: number }>
}

export default function MarketOverview() {
  const navigate = useNavigate()
  const [tickers, setTickers] = useState<TickerData[]>([])
  const [marketSummary, setMarketSummary] = useState<MarketSummary | null>(null)
  const [isMarketOpen, setIsMarketOpen] = useState(true)
  const [lastUpdate, setLastUpdate] = useState<Date>(new Date())
  const [wsConnected, setWsConnected] = useState(false)

  // Fetch initial data
  const fetchMarketData = useCallback(async () => {
    try {
      const [tickersRes, summaryRes] = await Promise.all([
        fetch('/api/tickers'),
        fetch('/api/market/summary')
      ])
      
      const tickersData = await tickersRes.json()
      const summaryData = await summaryRes.json()
      
      setTickers(tickersData.tickers || [])
      setMarketSummary(summaryData)
      
      // Check if market is delayed (more than 50% tickers delayed)
      const delayedCount = tickersData.tickers?.filter((t: TickerData) => t.is_delayed).length || 0
      setIsMarketOpen(delayedCount < (tickersData.tickers?.length || 1) / 2)
      setLastUpdate(new Date())
    } catch (error) {
      console.error('Failed to fetch market data:', error)
    }
  }, [])

  useEffect(() => {
    fetchMarketData()
    
    // Set up WebSocket connection
    const ws = new WebSocket(`ws://${window.location.host.replace('3000', '8000')}/ws/live`)
    
    ws.onopen = () => {
      setWsConnected(true)
      console.log('WebSocket connected')
    }
    
    ws.onmessage = (event) => {
      try {
        const message = JSON.parse(event.data)
        if (message.type === 'tick' && message.data) {
          const tick = message.data
          
          setTickers(prev => {
            const existing = prev.findIndex(t => t.ticker === tick.ticker)
            if (existing >= 0) {
              const updated = [...prev]
              updated[existing] = {
                ...updated[existing],
                price: tick.close,
                change_pct: tick.change_pct,
                is_delayed: tick.is_delayed
              }
              return updated
            }
            return prev
          })
          
          setLastUpdate(new Date())
        }
      } catch (e) {
        console.error('Error parsing WebSocket message:', e)
      }
    }
    
    ws.onclose = () => {
      setWsConnected(false)
      console.log('WebSocket disconnected')
    }
    
    ws.onerror = (error) => {
      console.error('WebSocket error:', error)
    }
    
    // Poll for market summary every 10 seconds
    const interval = setInterval(fetchMarketData, 10000)
    
    return () => {
      ws.close()
      clearInterval(interval)
    }
  }, [fetchMarketData])

  // Calculate index value (simple average of all prices weighted equally)
  const indexValue = tickers.reduce((sum, t) => sum + t.price, 0) / Math.max(tickers.length, 1)
  const indexChange = tickers.reduce((sum, t) => sum + t.change_pct, 0) / Math.max(tickers.length, 1)

  const getChangeColor = (pct: number) => {
    if (pct > 0) return 'text-gain'
    if (pct < 0) return 'text-loss'
    return 'text-gray-400'
  }

  const getBgColor = (pct: number) => {
    if (pct >= 3) return 'bg-gain'
    if (pct >= 1) return 'bg-gain/70'
    if (pct >= 0.5) return 'bg-gain/40'
    if (pct > 0) return 'bg-gain/20'
    if (pct === 0) return 'bg-gray-700'
    if (pct <= -3) return 'bg-loss'
    if (pct <= -1) return 'bg-loss/70'
    if (pct <= -0.5) return 'bg-loss/40'
    return 'bg-loss/20'
  }

  return (
    <div className="p-6 max-w-[1800px] mx-auto">
      {/* Header */}
      <div className="mb-6">
        <h1 className="text-3xl font-bold mb-2">Nifty 50 Live Pulse</h1>
        <div className="flex items-center gap-4 text-sm text-gray-400">
          <span className={`flex items-center gap-1 ${wsConnected ? 'text-gain' : 'text-loss'}`}>
            <Activity size={16} />
            {wsConnected ? 'Live' : 'Disconnected'}
          </span>
          <span className="flex items-center gap-1">
            <Clock size={16} />
            Last update: {lastUpdate.toLocaleTimeString()}
          </span>
          {!isMarketOpen && (
            <span className="text-yellow-500">⚠️ Market Closed - Delayed Data</span>
          )}
        </div>
      </div>

      {/* Index Card */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
        <div className="bg-gray-900 rounded-lg p-4 col-span-2">
          <div className="text-sm text-gray-400 mb-1">Nifty 50 Index</div>
          <div className="text-4xl font-mono font-bold">{indexValue.toFixed(2)}</div>
          <div className={`text-lg font-mono flex items-center gap-2 mt-1 ${getChangeColor(indexChange)}`}>
            {indexChange >= 0 ? <TrendingUp size={20} /> : <TrendingDown size={20} />}
            {indexChange >= 0 ? '+' : ''}{indexChange.toFixed(2)}%
          </div>
        </div>

        {/* Market Breadth */}
        <div className="bg-gray-900 rounded-lg p-4">
          <div className="text-sm text-gray-400 mb-2">Market Breadth</div>
          {marketSummary ? (
            <>
              <div className="flex h-8 rounded overflow-hidden mb-2">
                <div 
                  className="bg-gain transition-all" 
                  style={{ width: `${(marketSummary.breadth.advances / 50) * 100}%` }}
                />
                <div 
                  className="bg-gray-600 transition-all"
                  style={{ width: `${(marketSummary.breadth.unchanged / 50) * 100}%` }}
                />
                <div 
                  className="bg-loss transition-all"
                  style={{ width: `${(marketSummary.breadth.declines / 50) * 100}%` }}
                />
              </div>
              <div className="flex justify-between text-xs">
                <span className="text-gain">▲ {marketSummary.breadth.advances}</span>
                <span className="text-gray-400">─ {marketSummary.breadth.unchanged}</span>
                <span className="text-loss">▼ {marketSummary.breadth.declines}</span>
              </div>
            </>
          ) : (
            <div className="text-gray-500">Loading...</div>
          )}
        </div>
      </div>

      {/* Top Gainers / Losers */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-4 mb-6">
        <div className="bg-gray-900 rounded-lg p-4">
          <h3 className="text-lg font-semibold text-gain mb-3 flex items-center gap-2">
            <TrendingUp size={20} /> Top Gainers
          </h3>
          <div className="space-y-2">
            {marketSummary?.top_gainers?.slice(0, 5).map((gainer, i) => (
              <div 
                key={gainer.ticker}
                className="flex justify-between items-center py-2 border-b border-gray-800 cursor-pointer hover:bg-gray-800 px-2 rounded"
                onClick={() => navigate(`/ticker/${gainer.ticker}`)}
              >
                <span className="font-mono">{i + 1}. {gainer.ticker.replace('.NS', '')}</span>
                <span className="font-mono text-gain">+{gainer.change_pct.toFixed(2)}%</span>
              </div>
            )) || <div className="text-gray-500">No gainers</div>}
          </div>
        </div>

        <div className="bg-gray-900 rounded-lg p-4">
          <h3 className="text-lg font-semibold text-loss mb-3 flex items-center gap-2">
            <TrendingDown size={20} /> Top Losers
          </h3>
          <div className="space-y-2">
            {marketSummary?.top_losers?.slice(0, 5).map((loser, i) => (
              <div 
                key={loser.ticker}
                className="flex justify-between items-center py-2 border-b border-gray-800 cursor-pointer hover:bg-gray-800 px-2 rounded"
                onClick={() => navigate(`/ticker/${loser.ticker}`)}
              >
                <span className="font-mono">{i + 1}. {loser.ticker.replace('.NS', '')}</span>
                <span className="font-mono text-loss">{loser.change_pct.toFixed(2)}%</span>
              </div>
            )) || <div className="text-gray-500">No losers</div>}
          </div>
        </div>
      </div>

      {/* Heat Map */}
      <div className="bg-gray-900 rounded-lg p-4">
        <h3 className="text-lg font-semibold mb-4">Market Heat Map</h3>
        <HeatMap 
          tickers={tickers} 
          onTickerClick={(ticker) => navigate(`/ticker/${ticker}`)}
          getBgColor={getBgColor}
        />
      </div>
    </div>
  )
}
