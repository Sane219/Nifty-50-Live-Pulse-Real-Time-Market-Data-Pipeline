import React, { useState, useEffect } from 'react'
import { useParams, useNavigate } from 'react-router-dom'
import { ArrowLeft, TrendingUp, TrendingDown } from 'lucide-react'
import CandlestickChart from '../components/CandlestickChart'
import RSIChart from '../components/RSIChart'
import MACDChart from '../components/MACDChart'

interface CandleData {
  timestamp: string
  open: number
  high: number
  low: number
  close: number
  volume: number
}

interface Indicators {
  sma_5?: number | null
  sma_20?: number | null
  rsi?: number
  macd?: number | null
  macd_signal?: number | null
  macd_histogram?: number | null
  bb_upper?: number | null
  bb_middle?: number | null
  bb_lower?: number | null
  vwap?: number | null
}

export default function StockDetail() {
  const { symbol } = useParams<{ symbol: string }>()
  const navigate = useNavigate()
  
  const [ticker, setTicker] = useState(symbol || '')
  const [candles, setCandles] = useState<CandleData[]>([])
  const [indicators, setIndicators] = useState<Indicators>({})
  const [interval, setInterval] = useState<'1m' | '5m' | '1h'>('1m')
  const [currentPrice, setCurrentPrice] = useState(0)
  const [changePct, setChangePct] = useState(0)
  const [isLoading, setIsLoading] = useState(true)

  const fullTicker = ticker.endsWith('.NS') ? ticker : `${ticker}.NS`

  // Fetch historical data
  useEffect(() => {
    if (!fullTicker) return
    
    const fetchData = async () => {
      try {
        const [historyRes, indicatorsRes] = await Promise.all([
          fetch(`/api/ticker/${fullTicker}/history?interval=${interval}`),
          fetch(`/api/ticker/${fullTicker}/indicators`)
        ])
        
        const historyData = await historyRes.json()
        const indicatorsData = await indicatorsRes.json()
        
        setCandles(historyData.candles || [])
        setIndicators(indicatorsData.indicators || {})
        
        if (historyData.candles?.length > 0) {
          const lastCandle = historyData.candles[historyData.candles.length - 1]
          setCurrentPrice(lastCandle.close)
        }
        
        setIsLoading(false)
      } catch (error) {
        console.error('Failed to fetch data:', error)
        setIsLoading(false)
      }
    }
    
    fetchData()
    
    // Set up WebSocket for live updates
    const ws = new WebSocket(`ws://${window.location.host.replace('3000', '8000')}/ws/ticker/${fullTicker}`)
    
    ws.onopen = () => console.log('Ticker WS connected')
    
    ws.onmessage = (event) => {
      try {
        const message = JSON.parse(event.data)
        if (message.type === 'ticker_tick' && message.data) {
          const tick = message.data
          setCurrentPrice(tick.close)
          setChangePct(tick.change_pct)
          
          // Update indicators if available
          if (tick.indicators) {
            setIndicators(tick.indicators)
          }
        }
      } catch (e) {
        console.error('Error parsing WS message:', e)
      }
    }
    
    return () => ws.close()
  }, [fullTicker, interval])

  const getChangeColor = (pct: number) => pct >= 0 ? 'text-gain' : 'text-loss'
  const getTrendIcon = (pct: number) => pct >= 0 ? TrendingUp : TrendingDown

  return (
    <div className="p-6 max-w-[1800px] mx-auto">
      {/* Header */}
      <div className="mb-6">
        <button
          onClick={() => navigate('/')}
          className="flex items-center gap-2 text-gray-400 hover:text-white mb-4 transition-colors"
        >
          <ArrowLeft size={20} />
          Back to Overview
        </button>
        
        <div className="flex items-end justify-between">
          <div>
            <h1 className="text-3xl font-bold font-mono">{fullTicker.replace('.NS', '')}</h1>
            <div className={`text-2xl font-mono mt-2 ${getChangeColor(changePct)}`}>
              ₹{currentPrice.toFixed(2)}
            </div>
            <div className={`text-lg font-mono flex items-center gap-2 ${getChangeColor(changePct)}`}>
              {getTrendIcon(changePct)}
              {changePct >= 0 ? '+' : ''}{changePct.toFixed(2)}%
            </div>
          </div>
          
          {/* Interval selector */}
          <div className="flex gap-2">
            {(['1m', '5m', '1h'] as const).map((int) => (
              <button
                key={int}
                onClick={() => setInterval(int)}
                className={`px-4 py-2 rounded font-mono transition-colors ${
                  interval === int 
                    ? 'bg-blue-600 text-white' 
                    : 'bg-gray-800 text-gray-400 hover:bg-gray-700'
                }`}
              >
                {int}
              </button>
            ))}
          </div>
        </div>
      </div>

      {isLoading ? (
        <div className="text-center py-20 text-gray-500">Loading chart data...</div>
      ) : (
        <>
          {/* Main Chart */}
          <div className="bg-gray-900 rounded-lg p-4 mb-4">
            <h3 className="text-lg font-semibold mb-4">Price Chart with Bollinger Bands</h3>
            <CandlestickChart 
              candles={candles}
              bbUpper={indicators.bb_upper}
              bbMiddle={indicators.bb_middle}
              bbLower={indicators.bb_lower}
            />
          </div>

          {/* RSI Chart */}
          <div className="bg-gray-900 rounded-lg p-4 mb-4">
            <h3 className="text-lg font-semibold mb-4">RSI (14)</h3>
            <RSIChart rsi={indicators.rsi || 50} />
          </div>

          {/* MACD Chart */}
          <div className="bg-gray-900 rounded-lg p-4 mb-4">
            <h3 className="text-lg font-semibold mb-4">MACD (12, 26, 9)</h3>
            <MACDChart 
              macd={indicators.macd || 0}
              signal={indicators.macd_signal || 0}
              histogram={indicators.macd_histogram || 0}
            />
          </div>

          {/* Metrics Table */}
          <div className="bg-gray-900 rounded-lg p-4">
            <h3 className="text-lg font-semibold mb-4">Key Metrics</h3>
            <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-8 gap-4">
              {candles.length > 0 && (
                <>
                  <MetricCard label="Open" value={`₹${candles[candles.length - 1].open.toFixed(2)}`} />
                  <MetricCard label="High" value={`₹${candles[candles.length - 1].high.toFixed(2)}`} />
                  <MetricCard label="Low" value={`₹${candles[candles.length - 1].low.toFixed(2)}`} />
                  <MetricCard label="Close" value={`₹${candles[candles.length - 1].close.toFixed(2)}`} />
                  <MetricCard label="Volume" value={candles[candles.length - 1].volume.toLocaleString()} />
                </>
              )}
              <MetricCard label="VWAP" value={indicators.vwap ? `₹${indicators.vwap.toFixed(2)}` : 'N/A'} />
              <MetricCard label="SMA 5" value={indicators.sma_5 ? `₹${indicators.sma_5.toFixed(2)}` : 'N/A'} />
              <MetricCard label="SMA 20" value={indicators.sma_20 ? `₹${indicators.sma_20.toFixed(2)}` : 'N/A'} />
            </div>
          </div>
        </>
      )}
    </div>
  )
}

function MetricCard({ label, value }: { label: string; value: string }) {
  return (
    <div className="bg-gray-800 rounded p-3">
      <div className="text-xs text-gray-400 mb-1">{label}</div>
      <div className="font-mono text-lg">{value}</div>
    </div>
  )
}
