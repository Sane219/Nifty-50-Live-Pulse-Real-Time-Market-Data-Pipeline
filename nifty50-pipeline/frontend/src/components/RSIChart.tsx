import React from 'react'
import { AreaChart, Area, XAxis, YAxis, Tooltip, ResponsiveContainer, ReferenceLine } from 'recharts'

interface RSIChartProps {
  rsi: number
}

export default function RSIChart({ rsi }: RSIChartProps) {
  const data = [{ value: rsi }]

  // Determine color based on RSI level
  const getRSIColor = (value: number) => {
    if (value >= 70) return '#ff1744' // Overbought - red
    if (value <= 30) return '#00c853' // Oversold - green
    return '#666' // Neutral
  }

  const rsiColor = getRSIColor(rsi)

  return (
    <div className="h-[150px]">
      <ResponsiveContainer width="100%" height="100%">
        <AreaChart data={data}>
          <XAxis hide />
          <YAxis 
            domain={[0, 100]}
            tick={{ fill: '#666', fontSize: 12 }}
            axisLine={{ stroke: '#333' }}
            tickLine={{ stroke: '#333' }}
          />
          <Tooltip
            contentStyle={{ 
              backgroundColor: '#1a1a1a', 
              border: '1px solid #333',
              color: '#fff'
            }}
            formatter={(value: any) => [value.toFixed(2), 'RSI']}
          />
          
          {/* Overbought line */}
          <ReferenceLine 
            y={70} 
            stroke="#ff1744" 
            strokeDasharray="3 3"
            label={{ value: 'Overbought (70)', fill: '#ff1744', fontSize: 10 }}
          />
          
          {/* Oversold line */}
          <ReferenceLine 
            y={30} 
            stroke="#00c853" 
            strokeDasharray="3 3"
            label={{ value: 'Oversold (30)', fill: '#00c853', fontSize: 10 }}
          />
          
          {/* Middle line */}
          <ReferenceLine 
            y={50} 
            stroke="#666" 
            strokeDasharray="3 3"
          />
          
          <Area 
            type="monotone" 
            dataKey="value" 
            stroke={rsiColor}
            strokeWidth={2}
            fill={rsiColor}
            fillOpacity={0.3}
          />
        </AreaChart>
      </ResponsiveContainer>
      
      <div className="text-center mt-2 font-mono text-lg" style={{ color: rsiColor }}>
        RSI: {rsi.toFixed(2)}
        {rsi >= 70 && ' (Overbought)'}
        {rsi <= 30 && ' (Oversold)'}
      </div>
    </div>
  )
}
