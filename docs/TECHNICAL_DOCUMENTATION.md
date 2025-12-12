# Technical Documentation: Cryptocurrency Streaming System

## Table of Contents
1. [Architecture Diagrams](#architecture-diagrams)
2. [Component Details](#component-details)
3. [Code Walkthrough](#code-walkthrough)
4. [Message Flow](#message-flow)
5. [Configuration Guide](#configuration-guide)

---

## Architecture Diagrams

### High-Level System Architecture

```mermaid
graph TB
    subgraph External
        API[CoinGecko API<br/>Public REST API]
    end
    
    subgraph Backend Services
        PROD[Producer Service<br/>Node.js]
        CONS[Consumer Service<br/>Node.js]
        SRV[API Server<br/>Express + WebSocket]
    end
    
    subgraph Kafka Infrastructure
        ZK[Zookeeper<br/>Port 2181]
        KB[Kafka Broker<br/>Port 9092]
        T1[(Topic: crypto_raw)]
        T2[(Topic: crypto_processed)]
    end
    
    subgraph Frontend
        UI[React Dashboard<br/>Vite Dev Server]
    end
    
    API -->|HTTP GET<br/>Every 5s| PROD
    PROD -->|Publish| T1
    T1 -->|Subscribe| CONS
    CONS -->|Process & Publish| T2
    T2 -->|Subscribe| SRV
    SRV <-->|WebSocket<br/>Real-time| UI
    SRV -->|REST API| UI
    ZK -.->|Coordination| KB
    KB -.->|Manages| T1
    KB -.->|Manages| T2
    
    style API fill:#4ade80
    style PROD fill:#60a5fa
    style CONS fill:#a78bfa
    style SRV fill:#f472b6
    style UI fill:#fb923c
    style KB fill:#fbbf24
```

### Data Flow Sequence

```mermaid
sequenceDiagram
    participant CG as CoinGecko API
    participant P as Producer
    participant K1 as Kafka: crypto_raw
    participant C as Consumer
    participant K2 as Kafka: crypto_processed
    participant S as API Server
    participant UI as React Dashboard
    
    loop Every 5 seconds
        P->>CG: GET /simple/price
        CG-->>P: JSON response
        P->>P: Validate & structure
        P->>K1: Publish message
    end
    
    K1->>C: Consume message
    C->>C: Apply sliding window
    C->>C: Calculate average
    C->>C: Detect anomalies
    C->>K2: Publish processed data
    
    K2->>S: Consume processed data
    S->>S: Update cache
    S->>UI: Broadcast via WebSocket
    UI->>UI: Update UI components
```

### Component Interaction Diagram

```mermaid
graph LR
    subgraph Producer Flow
        A1[Fetch API] --> A2[Validate]
        A2 --> A3[Serialize JSON]
        A3 --> A4[Publish to Kafka]
    end
    
    subgraph Consumer Flow
        B1[Consume Message] --> B2[Parse JSON]
        B2 --> B3[Update Window]
        B3 --> B4[Calculate Metrics]
        B4 --> B5[Detect Anomalies]
        B5 --> B6[Publish Processed]
    end
    
    subgraph Server Flow
        C1[Consume Processed] --> C2[Update Cache]
        C2 --> C3[Broadcast WebSocket]
        C3 --> C4[Client Update]
    end
    
    A4 -.-> B1
    B6 -.-> C1
```

---

## Component Details

### 1. Producer Service

**File**: `backend/src/producer.js`

**Dependencies**:
- `kafkajs` - Kafka client library
- `axios` - HTTP client for API requests
- `dotenv` - Environment configuration

**Key Functions**:

```javascript
// Fetches cryptocurrency prices from CoinGecko
async function fetchCryptoPrices()

// Sends messages to Kafka topic
async function sendToKafka(messages)

// Main loop - runs continuously
async function startProducer()
```

**Configuration**:
- Fetch interval: 5000ms (5 seconds)
- Retry attempts: 8
- Initial retry time: 100ms

**Error Handling**:
- Network failures: Logged, continues operation
- Kafka connection errors: Automatic retry with backoff
- Invalid API responses: Filtered out, logged

---

### 2. Consumer Service

**File**: `backend/src/consumer.js`

**Dependencies**:
- `kafkajs` - Kafka client library
- `dotenv` - Environment configuration

**Key Functions**:

```javascript
// Removes data older than window size
function cleanOldData(coin, currentTime)

// Calculates average price over window
function calculateAverage(history)

// Detects price spikes and drops
function detectAnomaly(currentPrice, previousPrice)

// Processes each incoming message
async function processMessage(message)
```

**Data Structures**:
```javascript
// Map: coin name -> array of price history
priceHistory = Map<string, Array<{price: number, timestamp: number}>>
```

**Processing Pipeline**:
1. Deserialize incoming message
2. Clean old data from sliding window
3. Add current price to history
4. Calculate 60-second average
5. Detect anomalies (>1% change)
6. Enrich data with metrics
7. Publish to processed topic

---

### 3. API Server

**File**: `backend/src/server.js`

**Dependencies**:
- `express` - Web framework
- `cors` - Cross-origin resource sharing
- `ws` - WebSocket library
- `kafkajs` - Kafka client

**REST Endpoints**:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/health` | GET | Health check and system info |
| `/api/latest` | GET | Latest data for all coins |
| `/api/latest/:coin` | GET | Latest data for specific coin |
| `/api/history` | GET | Historical messages (query params: limit, coin) |
| `/api/stats` | GET | System statistics |

**WebSocket Events**:

| Event | Direction | Payload |
|-------|-----------|---------|
| `initial` | Server → Client | Current state for all coins |
| `update` | Server → Client | Real-time price update |

**Caching Strategy**:
- In-memory Map for latest data per coin
- Array of last 100 messages for history
- FIFO eviction when limit exceeded

---

### 4. React Dashboard

**File**: `frontend/src/App.jsx`

**State Management**:
```javascript
const [cryptoData, setCryptoData] = useState(new Map())
const [stats, setStats] = useState({ totalMessages, activeCoins, uptime })
const [isConnected, setIsConnected] = useState(false)
const [error, setError] = useState(null)
```

**WebSocket Lifecycle**:
1. **Connection**: Automatic on component mount
2. **Initial Data**: Received on connection
3. **Updates**: Real-time via `update` events
4. **Reconnection**: Automatic after 3 seconds on disconnect
5. **Cleanup**: Disconnect on component unmount

**UI Components**:

```mermaid
graph TD
    A[App Container] --> B[Header]
    A --> C[Statistics Dashboard]
    A --> D[Crypto Cards Grid]
    A --> E[Footer]
    
    B --> B1[Title]
    B --> B2[Status Badge]
    
    C --> C1[Active Coins]
    C --> C2[Total Messages]
    C --> C3[Uptime]
    C --> C4[Connection Status]
    
    D --> D1[Bitcoin Card]
    D --> D2[Ethereum Card]
    D --> D3[Other Coins...]
    
    D1 --> D1A[Icon]
    D1 --> D1B[Price]
    D1 --> D1C[Change %]
    D1 --> D1D[60s Average]
    D1 --> D1E[Alert Badge]
```

---

## Code Walkthrough

### Producer: Fetching and Publishing

```javascript
// 1. Construct API URL with coin parameters
const url = `${apiUrl}/simple/price?ids=${coins}&vs_currencies=usd&include_24hr_change=true`

// 2. Fetch data from CoinGecko
const response = await axios.get(url)

// 3. Transform into Kafka messages
for (const [coin, priceData] of Object.entries(response.data)) {
  messages.push({
    key: coin,  // Partition key for ordering
    value: JSON.stringify({
      coin,
      price_usd: priceData.usd,
      change_24h: priceData.usd_24h_change,
      timestamp: new Date().toISOString(),
      source: 'coingecko'
    })
  })
}

// 4. Publish to Kafka
await producer.send({
  topic: 'crypto_raw',
  messages
})
```

### Consumer: Stream Processing

```javascript
// 1. Consume message from crypto_raw
const data = JSON.parse(message.value.toString())

// 2. Maintain sliding window (60 seconds)
const history = cleanOldData(coin, currentTime)
history.push({ price: price_usd, timestamp: currentTime })

// 3. Calculate metrics
const avgPrice = calculateAverage(history)
const changePercent = ((currentPrice - previousPrice) / previousPrice) * 100

// 4. Detect anomalies
const anomaly = changePercent >= 1.0 ? 'spike' 
              : changePercent <= -1.0 ? 'drop' 
              : null

// 5. Publish enriched data
await producer.send({
  topic: 'crypto_processed',
  messages: [{
    key: coin,
    value: JSON.stringify({
      ...data,
      avg_price_60s: avgPrice,
      alert: anomaly,
      window_size: history.length
    })
  }]
})
```

### React: WebSocket Integration

```javascript
// 1. Establish WebSocket connection
const ws = new WebSocket('ws://localhost:5000')

// 2. Handle incoming messages
ws.onmessage = (event) => {
  const message = JSON.parse(event.data)
  
  if (message.type === 'initial') {
    // Load initial state
    setCryptoData(new Map(message.data.map(item => [item.coin, item])))
  } else if (message.type === 'update') {
    // Update single coin
    setCryptoData(prev => {
      const newMap = new Map(prev)
      newMap.set(message.data.coin, message.data)
      return newMap
    })
  }
}

// 3. Auto-reconnect on disconnect
ws.onclose = () => {
  setTimeout(() => connectWebSocket(), 3000)
}
```

---

## Message Flow

### Raw Message (crypto_raw topic)

```json
{
  "coin": "bitcoin",
  "price_usd": 43500.00,
  "change_24h": 2.5,
  "timestamp": "2025-12-11T18:12:00Z",
  "source": "coingecko"
}
```

### Processed Message (crypto_processed topic)

```json
{
  "coin": "bitcoin",
  "price_usd": 43500.00,
  "previous_price": 43800.00,
  "change_pct": -0.68,
  "avg_price_60s": 43650.00,
  "window_size": 12,
  "alert": null,
  "alert_change": null,
  "timestamp": "2025-12-11T18:12:00Z",
  "processed_at": "2025-12-11T18:12:01Z",
  "change_24h": 2.5,
  "source": "coingecko"
}
```

### WebSocket Update Event

```json
{
  "type": "update",
  "data": {
    "coin": "bitcoin",
    "price_usd": 43500.00,
    "change_pct": -0.68,
    "avg_price_60s": 43650.00,
    "alert": "drop",
    "alert_change": -1.2,
    "window_size": 12
  }
}
```

---

## Configuration Guide

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKER` | localhost:9092 | Kafka broker address |
| `KAFKA_TOPIC_RAW` | crypto_raw | Topic for raw price data |
| `KAFKA_TOPIC_PROCESSED` | crypto_processed | Topic for processed data |
| `COINGECKO_API_URL` | https://api.coingecko.com/api/v3 | CoinGecko API base URL |
| `FETCH_INTERVAL_MS` | 5000 | Producer fetch interval (ms) |
| `COINS` | bitcoin,ethereum,... | Comma-separated coin list |
| `WINDOW_SIZE_MS` | 60000 | Sliding window size (ms) |
| `SPIKE_THRESHOLD_PERCENT` | 1.0 | Spike detection threshold (%) |
| `DROP_THRESHOLD_PERCENT` | 1.0 | Drop detection threshold (%) |
| `API_PORT` | 5000 | API server port |
| `CORS_ORIGIN` | http://localhost:5173 | Allowed CORS origin |

### Kafka Topic Configuration

Both topics use default Kafka settings:
- **Partitions**: 1 (single partition for ordering)
- **Replication Factor**: 1 (single broker)
- **Retention**: 7 days (Kafka default)
- **Compression**: None

For production, consider:
- Multiple partitions for parallelism
- Replication factor ≥ 3 for fault tolerance
- Compression (snappy/lz4) for bandwidth optimization

---

## Performance Metrics

### Expected Throughput
- **Producer**: 5 messages/second (1 per coin)
- **Consumer**: 5 messages/second processing
- **API Server**: 5 broadcasts/second
- **Latency**: <100ms end-to-end

### Resource Usage
- **Kafka**: ~512MB RAM
- **Zookeeper**: ~256MB RAM
- **Backend Services**: ~100MB RAM each
- **Frontend**: ~50MB RAM

### Scalability Limits
- **Single Broker**: ~10,000 messages/second
- **WebSocket Clients**: ~1,000 concurrent connections
- **Window Size**: Limited by available memory

---

## Troubleshooting

### Common Issues

**1. Kafka Connection Refused**
```bash
# Check if Kafka is running
docker-compose ps

# Restart Kafka
docker-compose restart kafka
```

**2. WebSocket Connection Failed**
- Ensure API server is running on port 5000
- Check CORS configuration
- Verify firewall settings

**3. No Data in Dashboard**
- Confirm Producer is running and fetching data
- Check Consumer is processing messages
- Verify API server is consuming from crypto_processed

**4. Anomaly Detection Not Working**
- Ensure sufficient price volatility (>1% change)
- Check window has enough samples
- Verify threshold configuration

---

## Security Considerations

### Current Implementation
- No authentication (development only)
- Public API (no rate limiting)
- Local network only

### Production Recommendations
1. **Authentication**: Add JWT tokens for API access
2. **Rate Limiting**: Implement request throttling
3. **HTTPS/WSS**: Use TLS encryption
4. **API Keys**: Secure CoinGecko API key
5. **Kafka ACLs**: Restrict topic access
6. **Input Validation**: Sanitize all inputs
7. **CORS**: Restrict to specific domains

---

## Conclusion

This technical documentation provides a comprehensive overview of the cryptocurrency streaming system architecture, implementation details, and operational guidelines. The system demonstrates enterprise-grade patterns for real-time data processing using Apache Kafka.
