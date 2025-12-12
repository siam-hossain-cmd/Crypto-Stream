# Quick Start Guide

## Prerequisites

Before starting, ensure you have:
- ✅ **Node.js** v18 or higher ([Download](https://nodejs.org/))
- ✅ **Docker Desktop** ([Download](https://www.docker.com/products/docker-desktop/))
- ✅ **npm** (comes with Node.js)

---

## Installation Steps

### Step 1: Navigate to Project Directory

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
```

### Step 2: Start Kafka Infrastructure

```bash
# Start Zookeeper and Kafka in Docker
docker-compose up -d

# Verify containers are running
docker-compose ps
```

You should see both `crypto-zookeeper` and `crypto-kafka` running.

**Wait 30 seconds** for Kafka to fully initialize.

### Step 3: Install Backend Dependencies

```bash
cd backend
npm install
```

### Step 4: Install Frontend Dependencies

```bash
cd ../frontend
npm install
```

---

## Running the System

You'll need **4 terminal windows** to run all services:

### Terminal 1: Producer

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run producer
```

**Expected Output**:
```
🚀 Starting Cryptocurrency Price Producer...
✅ Connected to Kafka broker
📊 [BITCOIN] $43500.00 (2.50%)
📊 [ETHEREUM] $2280.00 (1.20%)
✅ Sent 5 messages to crypto_raw
```

### Terminal 2: Consumer

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run consumer
```

**Expected Output**:
```
🚀 Starting Cryptocurrency Stream Processor...
✅ Connected to Kafka broker
📈 [BITCOIN] $43500.00 | Change: -0.68% | Avg(60s): $43650.00 | Window: 12
🚀 ALERT: BITCOIN SPIKE detected! 1.20%
```

### Terminal 3: API Server

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run server
```

**Expected Output**:
```
🚀 API Server running on http://localhost:5000
📡 WebSocket available on ws://localhost:5000
✅ Connected to Kafka broker
📨 [BITCOIN] $43500.00 → Broadcasted to 1 clients
```

### Terminal 4: Frontend

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/frontend"
npm run dev
```

**Expected Output**:
```
  VITE v5.x.x  ready in 500 ms

  ➜  Local:   http://localhost:5173/
  ➜  Network: use --host to expose
```

---

## Access the Dashboard

Open your browser to: **http://localhost:5173**

You should see:
- ✅ Real-time cryptocurrency prices
- ✅ Live price updates every 5 seconds
- ✅ Anomaly alerts (spikes/drops)
- ✅ Statistics dashboard
- ✅ Green "Connected" status indicator

---

## Verification Checklist

### ✅ Kafka is Running
```bash
docker exec -it crypto-kafka kafka-topics --list --bootstrap-server localhost:9092
```

**Expected**: You should see `crypto_raw` and `crypto_processed` topics.

### ✅ Producer is Publishing
```bash
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_raw \
  --from-beginning \
  --max-messages 5
```

**Expected**: JSON messages with cryptocurrency prices.

### ✅ Consumer is Processing
```bash
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_processed \
  --from-beginning \
  --max-messages 5
```

**Expected**: JSON messages with analytics (avg_price_60s, alerts, etc.).

### ✅ API Server is Responding
```bash
curl http://localhost:5000/api/health
```

**Expected**: JSON response with status "healthy".

### ✅ WebSocket is Connected
Open browser console (F12) on http://localhost:5173 and check for:
```
✅ WebSocket connected
```

---

## Stopping the System

### Stop All Services

Press `Ctrl+C` in each of the 4 terminal windows.

### Stop Docker Containers

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
docker-compose down
```

---

## Troubleshooting

### Problem: "ECONNREFUSED localhost:9092"

**Solution**: Kafka is not running.
```bash
docker-compose up -d
# Wait 30 seconds
```

### Problem: "WebSocket connection failed"

**Solution**: API server is not running.
```bash
cd backend
npm run server
```

### Problem: "No data in dashboard"

**Solution**: Producer or Consumer not running.
```bash
# Terminal 1
cd backend && npm run producer

# Terminal 2
cd backend && npm run consumer
```

### Problem: "Port 5000 already in use"

**Solution**: Kill the process using port 5000.
```bash
lsof -ti:5000 | xargs kill -9
```

---

## Next Steps

1. ✅ **Monitor Logs**: Watch terminal outputs for real-time activity
2. ✅ **Test Anomalies**: Wait for price changes >1% to see alerts
3. ✅ **Explore API**: Try other endpoints like `/api/latest` or `/api/stats`
4. ✅ **Customize**: Edit `.env` file to change coins, intervals, or thresholds

---

## Support

For issues or questions:
1. Check terminal logs for error messages
2. Verify all 4 services are running
3. Ensure Docker containers are healthy
4. Review the [Technical Documentation](./docs/TECHNICAL_DOCUMENTATION.md)

---

**🎉 Congratulations! Your real-time cryptocurrency streaming system is now running!**
