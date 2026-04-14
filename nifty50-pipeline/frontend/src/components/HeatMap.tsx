import React, { useState, useEffect } from 'react'

interface TickerData {
  ticker: string
  price: number
  change_pct: number
}

interface HeatMapProps {
  tickers: TickerData[]
  onTickerClick: (ticker: string) => void
  getBgColor: (pct: number) => string
}

export default function HeatMap({ tickers, onTickerClick, getBgColor }: HeatMapProps) {
  // Create 10x5 grid
  const rows = 5
  const cols = 10
  
  return (
    <div className="grid grid-cols-10 gap-1">
      {tickers.slice(0, 50).map((ticker) => (
        <div
          key={ticker.ticker}
          className={`${getBgColor(ticker.change_pct)} p-2 rounded cursor-pointer hover:opacity-80 transition-opacity min-h-[60px] flex flex-col justify-center`}
          onClick={() => onTickerClick(ticker.ticker)}
        >
          <div className="text-xs font-mono truncate" title={ticker.ticker}>
            {ticker.ticker.replace('.NS', '')}
          </div>
          <div className={`text-sm font-mono font-bold ${ticker.change_pct >= 0 ? 'text-white' : 'text-white'}`}>
            {ticker.change_pct >= 0 ? '+' : ''}{ticker.change_pct.toFixed(2)}%
          </div>
        </div>
      ))}
      {/* Fill empty cells if less than 50 tickers */}
      {Array.from({ length: Math.max(0, 50 - tickers.length) }).map((_, i) => (
        <div key={`empty-${i}`} className="bg-gray-800 p-2 rounded min-h-[60px]" />
      ))}
    </div>
  )
}
