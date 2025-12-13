import { useState, useEffect, useRef } from 'react';
import { LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer } from 'recharts';
import './index.css';

function App() {
  const [cryptoData, setCryptoData] = useState(new Map());
  const [stats, setStats] = useState({ totalMessages: 0, activeCoins: 0, uptime: 0 });
  const [isConnected, setIsConnected] = useState(false);
  const [error, setError] = useState(null);
  const [priceHistory, setPriceHistory] = useState(new Map()); // coin -> [{time, price}]
  const [alertHistory, setAlertHistory] = useState([]); // [{coin, type, change, timestamp}]
  const [selectedCoin, setSelectedCoin] = useState('bitcoin'); // For chart display
  const wsRef = useRef(null);
  const startTimeRef = useRef(Date.now());

  useEffect(() => {
    connectWebSocket();

    // Update uptime every second
    const uptimeInterval = setInterval(() => {
      const uptime = Math.floor((Date.now() - startTimeRef.current) / 1000);
      setStats(prev => ({ ...prev, uptime }));
    }, 1000);

    return () => {
      clearInterval(uptimeInterval);
      if (wsRef.current) {
        wsRef.current.close();
      }
    };
  }, []);

  const connectWebSocket = () => {
    try {
      // Use environment variable or default to Railway production URL
      const wsUrl = import.meta.env.VITE_WS_URL || 'wss://crypto-stream-api-production.up.railway.app';
      const ws = new WebSocket(wsUrl);

      ws.onopen = () => {
        console.log('✅ WebSocket connected');
        setIsConnected(true);
        setError(null);
      };

      ws.onmessage = (event) => {
        try {
          const message = JSON.parse(event.data);

          if (message.type === 'initial') {
            // Initial data load
            const dataMap = new Map();
            message.data.forEach(item => {
              dataMap.set(item.coin, item);
            });
            setCryptoData(dataMap);
            setStats(prev => ({
              ...prev,
              activeCoins: message.data.length,
              totalMessages: prev.totalMessages + message.data.length,
            }));
          } else if (message.type === 'update') {
            // Real-time update
            const coin = message.data.coin;
            const price = message.data.price_usd;
            const timestamp = new Date().toLocaleTimeString();

            setCryptoData(prev => {
              const newMap = new Map(prev);
              newMap.set(coin, message.data);
              return newMap;
            });

            // Track price history (keep last 20 points per coin)
            setPriceHistory(prev => {
              const newHistory = new Map(prev);
              const coinHistory = newHistory.get(coin) || [];
              const updated = [...coinHistory, { time: timestamp, price }].slice(-20);
              newHistory.set(coin, updated);
              return newHistory;
            });

            // Track alerts
            if (message.data.alert) {
              setAlertHistory(prev => {
                const newAlert = {
                  coin,
                  type: message.data.alert,
                  change: message.data.alert_change,
                  timestamp: new Date().toLocaleTimeString(),
                };
                return [newAlert, ...prev].slice(0, 10); // Keep last 10 alerts
              });
            }

            setStats(prev => ({
              ...prev,
              totalMessages: prev.totalMessages + 1,
              activeCoins: cryptoData.size,
            }));
          }
        } catch (err) {
          console.error('Error parsing message:', err);
        }
      };

      ws.onerror = (err) => {
        console.error('WebSocket error:', err);
        setError('WebSocket connection error. Make sure the backend server is running.');
        setIsConnected(false);
      };

      ws.onclose = () => {
        console.log('🔌 WebSocket disconnected');
        setIsConnected(false);

        // Attempt to reconnect after 3 seconds
        setTimeout(() => {
          console.log('🔄 Attempting to reconnect...');
          connectWebSocket();
        }, 3000);
      };

      wsRef.current = ws;
    } catch (err) {
      console.error('Error creating WebSocket:', err);
      setError('Failed to create WebSocket connection.');
    }
  };

  const formatPrice = (price) => {
    return new Intl.NumberFormat('en-US', {
      style: 'currency',
      currency: 'USD',
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).format(price);
  };

  const formatUptime = (seconds) => {
    const hours = Math.floor(seconds / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    const secs = seconds % 60;
    return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${secs.toString().padStart(2, '0')}`;
  };

  const getCoinEmoji = (coin) => {
    const emojiMap = {
      bitcoin: '₿',
      ethereum: 'Ξ',
      cardano: '₳',
      solana: '◎',
      polkadot: '●',
    };
    return emojiMap[coin] || '🪙';
  };

  const getChangeClass = (change) => {
    if (change > 0) return 'positive';
    if (change < 0) return 'negative';
    return 'neutral';
  };

  const cryptoArray = Array.from(cryptoData.values());

  if (error && !isConnected) {
    return (
      <div className="container">
        <div className="header">
          <h1>🚀 Crypto Stream</h1>
          <p>Real-Time Cryptocurrency Price Analysis</p>
        </div>
        <div className="error">
          <h2>⚠️ Connection Error</h2>
          <p>{error}</p>
          <p className="mt-2">Please ensure:</p>
          <ul style={{ textAlign: 'left', display: 'inline-block', marginTop: '1rem' }}>
            <li>Docker containers are running (docker-compose up -d)</li>
            <li>Backend server is running (npm run server)</li>
            <li>Producer is running (npm run producer)</li>
            <li>Consumer is running (npm run consumer)</li>
          </ul>
        </div>
      </div>
    );
  }

  return (
    <div className="container">
      {/* Header */}
      <div className="header">
        <h1>🚀 Crypto Stream</h1>
        <p>Real-Time Cryptocurrency Price Analysis with Apache Kafka</p>
        <div className="status-badge">
          <div className="status-indicator"></div>
          <span>{isConnected ? 'Connected' : 'Connecting...'}</span>
        </div>
      </div>

      {/* Statistics Dashboard */}
      <div className="card mb-4">
        <div className="card-header">
          <h2 className="card-title">📊 System Statistics</h2>
        </div>
        <div className="stats-grid">
          <div className="stat-item">
            <div className="stat-value">{stats.activeCoins}</div>
            <div className="stat-label">Active Coins</div>
          </div>
          <div className="stat-item">
            <div className="stat-value">{stats.totalMessages}</div>
            <div className="stat-label">Total Messages</div>
          </div>
          <div className="stat-item">
            <div className="stat-value">{formatUptime(stats.uptime)}</div>
            <div className="stat-label">Uptime</div>
          </div>
          <div className="stat-item">
            <div className="stat-value">{isConnected ? '🟢' : '🔴'}</div>
            <div className="stat-label">Status</div>
          </div>
        </div>
      </div>

      {/* Price History Chart */}
      <div className="card mb-4">
        <div className="card-header">
          <h2 className="card-title">📈 Price History</h2>
          <div className="coin-selector">
            {Array.from(cryptoData.keys()).map((coin) => (
              <button
                key={coin}
                onClick={() => setSelectedCoin(coin)}
                className={`coin-btn ${selectedCoin === coin ? 'active' : ''}`}
              >
                {getCoinEmoji(coin)} {coin}
              </button>
            ))}
          </div>
        </div>
        <div className="chart-container">
          {priceHistory.get(selectedCoin)?.length > 1 ? (
            <ResponsiveContainer width="100%" height={250}>
              <LineChart data={priceHistory.get(selectedCoin)}>
                <XAxis
                  dataKey="time"
                  stroke="var(--text-muted)"
                  fontSize={12}
                  tickLine={false}
                />
                <YAxis
                  stroke="var(--text-muted)"
                  fontSize={12}
                  tickLine={false}
                  tickFormatter={(value) => `$${value.toLocaleString()}`}
                  domain={['auto', 'auto']}
                />
                <Tooltip
                  contentStyle={{
                    background: 'var(--bg-card)',
                    border: '1px solid var(--accent-primary)',
                    borderRadius: '8px',
                    color: 'var(--text-primary)'
                  }}
                  formatter={(value) => [`$${value.toLocaleString()}`, 'Price']}
                />
                <Line
                  type="monotone"
                  dataKey="price"
                  stroke="var(--accent-primary)"
                  strokeWidth={2}
                  dot={false}
                  activeDot={{ r: 6, fill: 'var(--accent-primary)' }}
                />
              </LineChart>
            </ResponsiveContainer>
          ) : (
            <div className="chart-placeholder">
              <p>📊 Waiting for price data...</p>
              <p className="text-muted">Chart will appear after receiving updates</p>
            </div>
          )}
        </div>
      </div>

      {/* Alert History Panel */}
      <div className="card mb-4">
        <div className="card-header">
          <h2 className="card-title">🔔 Alert History</h2>
          <span className="alert-count">{alertHistory.length} alerts</span>
        </div>
        <div className="alert-panel">
          {alertHistory.length === 0 ? (
            <div className="alert-placeholder">
              <p>No alerts yet</p>
              <p className="text-muted">Alerts trigger when price changes &gt;1%</p>
            </div>
          ) : (
            <div className="alert-list">
              {alertHistory.map((alert, index) => (
                <div key={index} className={`alert-item ${alert.type}`}>
                  <div className="alert-icon">
                    {alert.type === 'spike' ? '🚀' : '⚠️'}
                  </div>
                  <div className="alert-content">
                    <div className="alert-coin">{alert.coin.toUpperCase()}</div>
                    <div className="alert-details">
                      {alert.type === 'spike' ? 'Price Spike' : 'Price Drop'}: {alert.change?.toFixed(2)}%
                    </div>
                  </div>
                  <div className="alert-time">{alert.timestamp}</div>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Cryptocurrency Cards */}
      {cryptoArray.length === 0 ? (
        <div className="loading">
          <div className="spinner"></div>
          <p>Waiting for cryptocurrency data...</p>
        </div>
      ) : (
        <div className="grid grid-2">
          {cryptoArray.map((crypto) => (
            <div key={crypto.coin} className="card crypto-card fade-in">
              {crypto.alert && (
                <div className={`alert-badge ${crypto.alert}`}>
                  {crypto.alert === 'spike' ? '🚀 SPIKE' : '⚠️ DROP'}
                </div>
              )}

              <div className="crypto-icon">
                {getCoinEmoji(crypto.coin)}
              </div>

              <div className="crypto-name">{crypto.coin}</div>

              <div className="crypto-price">
                {formatPrice(crypto.price_usd)}
              </div>

              <div className={`crypto-change ${getChangeClass(crypto.change_pct)}`}>
                {crypto.change_pct > 0 ? '▲' : crypto.change_pct < 0 ? '▼' : '●'}
                {Math.abs(crypto.change_pct).toFixed(2)}%
              </div>

              <div className="card-subtitle mt-2">
                {crypto.avg_price_60s && (
                  <div>
                    60s Avg: {formatPrice(crypto.avg_price_60s)}
                  </div>
                )}
                <div style={{ fontSize: '0.75rem', marginTop: '0.5rem', color: 'var(--text-muted)' }}>
                  Window: {crypto.window_size} samples
                </div>
                {crypto.alert_change && (
                  <div style={{ fontSize: '0.75rem', color: crypto.alert === 'spike' ? 'var(--accent-success)' : 'var(--accent-danger)' }}>
                    Alert: {crypto.alert_change.toFixed(2)}% change
                  </div>
                )}
              </div>
            </div>
          ))}
        </div>
      )}

      {/* Footer */}
      <div className="text-center mt-4" style={{ color: 'var(--text-muted)', fontSize: '0.875rem' }}>
        <p>Powered by Apache Kafka • CoinGecko API • React</p>
        <p className="mt-1">BSE2083 Assignment - Real-Time Data Streaming</p>
      </div>
    </div>
  );
}

export default App;
