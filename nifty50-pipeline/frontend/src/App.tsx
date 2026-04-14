import React from 'react'
import { Routes, Route } from 'react-router-dom'
import MarketOverview from './pages/MarketOverview'
import StockDetail from './pages/StockDetail'

function App() {
  return (
    <div className="min-h-screen bg-background">
      <Routes>
        <Route path="/" element={<MarketOverview />} />
        <Route path="/ticker/:symbol" element={<StockDetail />} />
      </Routes>
    </div>
  )
}

export default App
