# Real-Time Cryptocurrency Price Streaming and Analysis

A complete real-time data streaming system using **Apache Kafka**, **Node.js**, and **React** that continuously monitors cryptocurrency prices, detects anomalies, and provides live analytics.

## 🏗️ System Architecture

```
CoinGecko API → Producer → Kafka (crypto_raw) → Consumer → Kafka (crypto_processed) → Dashboard
```

## 🚀 Features

- **Real-time Price Streaming**: Fetches live crypto prices every 5 seconds
- **Stream Processing**: Sliding window aggregation and anomaly detection
- **Live Dashboard**: Beautiful React UI with real-time updates via WebSocket
- **Anomaly Alerts**: Detects price spikes and drops (>1% change)
- **Multi-Coin Support**: Tracks Bitcoin, Ethereum, Cardano, Solana, and Polkadot

## 📋 Prerequisites

- **Node.js** (v18 or higher)
- **Docker** and **Docker Compose**
- **npm** or **yarn**

## 🛠️ Installation

### 1. Clone and Setup

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
cp .env.example .env
```

### 2. Start Kafka Infrastructure

```bash
docker-compose up -d
```

Wait for Kafka to be ready (~30 seconds):

```bash
docker-compose logs -f kafka
```

### 3. Install Backend Dependencies

```bash
cd backend
npm install
```

### 4. Install Frontend Dependencies

```bash
cd ../frontend
npm install
```

## 🎯 Running the System

### Start All Services (Recommended)

```bash
# Terminal 1: Start Producer
cd backend
npm run producer

# Terminal 2: Start Consumer
cd backend
npm run consumer

# Terminal 3: Start API Server
cd backend
npm run server

# Terminal 4: Start Frontend
cd frontend
npm run dev
```

### Access the Dashboard

Open your browser to: **http://localhost:5173**

## 📁 Project Structure

```
PROJECT SII/
├── backend/
│   ├── src/
│   │   ├── producer.js       # Kafka Producer (fetches from CoinGecko)
│   │   ├── consumer.js       # Kafka Consumer (stream processing)
│   │   ├── server.js         # Express API + WebSocket server
│   │   └── config.js         # Configuration loader
│   └── package.json
├── frontend/
│   ├── src/
│   │   ├── App.jsx           # Main React application
│   │   ├── components/       # React components
│   │   └── styles/           # CSS modules
│   └── package.json
├── docker-compose.yml        # Kafka & Zookeeper setup
└── .env                      # Environment configuration
```

## 🧪 Testing

### Check Kafka Topics

```bash
docker exec -it crypto-kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Monitor Messages

```bash
# Raw messages
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_raw \
  --from-beginning

# Processed messages
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_processed \
  --from-beginning
```

## 🎨 Dashboard Features

- **Live Price Cards**: Real-time cryptocurrency prices
- **Trend Charts**: 60-second sliding window visualization
- **Anomaly Alerts**: Visual notifications for price spikes/drops
- **Statistics**: Total messages processed, active coins, system uptime

## 🛑 Stopping the System

```bash
# Stop Docker containers
docker-compose down

# Stop all Node.js processes (Ctrl+C in each terminal)
```

## 📊 Configuration

Edit `.env` file to customize:

- **Fetch interval**: `FETCH_INTERVAL_MS=5000` (5 seconds)
- **Coins to track**: `COINS=bitcoin,ethereum,cardano,solana,polkadot`
- **Anomaly thresholds**: `SPIKE_THRESHOLD_PERCENT=1.0`
- **Window size**: `WINDOW_SIZE_MS=60000` (60 seconds)

## 🏆 Assignment Requirements Met

✅ Real-time streaming application  
✅ Apache Kafka as message broker  
✅ Multiple systems integrated (Producer, Consumer, API, Frontend)  
✅ Message-driven architecture  
✅ Continuous improvement techniques (filtering, aggregation, anomaly detection)  
✅ External API integration (CoinGecko)  

## 📝 License

MIT License - Created for BSE2083 Assignment

## 👨‍💻 Author

Siam Hossain
