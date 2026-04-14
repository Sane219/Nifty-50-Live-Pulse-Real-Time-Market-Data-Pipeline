import React from 'react'
import { ComposedChart, Bar, Line, XAxis, YAxis, Tooltip, ResponsiveContainer, ReferenceLine } from 'recharts'

interface MACDChartProps {
  macd: number
  signal: number
  histogram: number
}

export default function MACDChart({ macd, signal, histogram }: MACDChartProps) {
  const data = [{ macd, signal, histogram }]

  // Determine colors based on histogram sign
  const histColor = histogram >= 0 ? '#00c853' : '#ff1744'

  return (
    <div className="h-[150px]">
      <ResponsiveContainer width="100%" height="100%">
        <ComposedChart data={data}>
          <XAxis hide />
          <YAxis 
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
            formatter={(value: any, name: any) => [value.toFixed(4), name]}
          />
          
          {/* Zero line */}
          <ReferenceLine 
            y={0} 
            stroke="#666" 
            strokeWidth={1}
          />
          
          {/* Histogram bars */}
          <Bar 
            dataKey="histogram" 
            fill={histColor}
            name="Histogram"
            minPointSize={1}
          />
          
          {/* MACD line */}
          <Line 
            type="monotone" 
            dataKey="macd" 
            stroke="#2196f3" 
            strokeWidth={2}
            dot={false}
            name="MACD"
          />
          
          {/* Signal line */}
          <Line 
            type="monotone" 
            dataKey="signal" 
            stroke="#ff9800" 
            strokeWidth={2}
            dot={false}
            name="Signal"
          />
        </ComposedChart>
      </ResponsiveContainer>
      
      <div className="flex justify-center gap-6 mt-2 text-sm font-mono">
        <span className="text-blue-400">MACD: {macd.toFixed(4)}</span>
        <span className="text-orange-400">Signal: {signal.toFixed(4)}</span>
        <span style={{ color: histColor }}>Hist: {histogram.toFixed(4)}</span>
      </div>
    </div>
  )
}
