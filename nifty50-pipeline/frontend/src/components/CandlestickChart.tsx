import React from 'react'
import { ComposedChart, Bar, Line, XAxis, YAxis, Tooltip, ResponsiveContainer, ReferenceLine } from 'recharts'

interface CandleData {
  timestamp: string
  open: number
  high: number
  low: number
  close: number
  volume: number
}

interface CandlestickChartProps {
  candles: CandleData[]
  bbUpper?: number | null
  bbMiddle?: number | null
  bbLower?: number | null
}

export default function CandlestickChart({ candles, bbUpper, bbMiddle, bbLower }: CandlestickChartProps) {
  if (!candles || candles.length === 0) {
    return <div className="h-[400px] flex items-center justify-center text-gray-500">No data available</div>
  }

  // Transform data for Recharts
  const chartData = candles.map((candle) => ({
    ...candle,
    time: new Date(candle.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }),
    bull: candle.close >= candle.open ? candle.close - candle.open : 0,
    bear: candle.close < candle.open ? candle.open - candle.close : 0,
    high_wick: candle.high,
    low_wick: candle.low,
  }))

  // Calculate price range
  const prices = candles.flatMap(c => [c.high, c.low])
  const minPrice = Math.min(...prices) * 0.995
  const maxPrice = Math.max(...prices) * 1.005

  return (
    <div className="h-[400px]">
      <ResponsiveContainer width="100%" height="100%">
        <ComposedChart data={chartData}>
          <XAxis 
            dataKey="time" 
            tick={{ fill: '#666', fontSize: 12 }}
            axisLine={{ stroke: '#333' }}
            tickLine={{ stroke: '#333' }}
          />
          <YAxis 
            domain={[minPrice, maxPrice]}
            tick={{ fill: '#666', fontSize: 12 }}
            axisLine={{ stroke: '#333' }}
            tickLine={{ stroke: '#333' }}
            orientation="right"
          />
          <Tooltip
            contentStyle={{ 
              backgroundColor: '#1a1a1a', 
              border: '1px solid #333',
              color: '#fff'
            }}
            labelStyle={{ color: '#888' }}
            formatter={(value: any, name: any) => {
              if (typeof value === 'number') {
                return [`₹${value.toFixed(2)}`, name]
              }
              return [value, name]
            }}
          />
          
          {/* Bollinger Bands */}
          {bbUpper && (
            <ReferenceLine 
              y={bbUpper} 
              stroke="#9333ea" 
              strokeDasharray="3 3"
              label={{ value: 'BB Upper', fill: '#9333ea', fontSize: 10, position: 'top' }}
            />
          )}
          {bbMiddle && (
            <ReferenceLine 
              y={bbMiddle} 
              stroke="#fbbf24" 
              strokeDasharray="3 3"
              label={{ value: 'BB Mid', fill: '#fbbf24', fontSize: 10, position: 'top' }}
            />
          )}
          {bbLower && (
            <ReferenceLine 
              y={bbLower} 
              stroke="#9333ea" 
              strokeDasharray="3 3"
              label={{ value: 'BB Lower', fill: '#9333ea', fontSize: 10, position: 'bottom' }}
            />
          )}
          
          {/* Volume bars at bottom */}
          <Bar 
            dataKey="volume" 
            yAxisId={1}
            fill="#444" 
            opacity={0.5}
            name="Volume"
          />
          
          {/* Candlestick representation using lines */}
          <Line 
            type="monotone" 
            dataKey="high" 
            stroke="transparent" 
            strokeWidth={0}
            name="High"
          />
          <Line 
            type="monotone" 
            dataKey="low" 
            stroke="transparent" 
            strokeWidth={0}
            name="Low"
          />
          <Line 
            type="step" 
            dataKey="close" 
            stroke="#00c853" 
            strokeWidth={2}
            dot={false}
            name="Close"
          />
        </ComposedChart>
      </ResponsiveContainer>
    </div>
  )
}
