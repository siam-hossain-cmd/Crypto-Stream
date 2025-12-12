# 🚀 Running the System - Simple Guide

## Option 1: Automatic (Recommended)

Just run this single command:

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
./start-all.sh
```

This will:
- ✅ Start Kafka & Zookeeper in Docker
- ✅ Open 4 terminal windows with Producer, Consumer, API Server, and Frontend
- ✅ Everything runs automatically

**Then open your browser to:** http://localhost:5173

---

## Option 2: Manual (Step-by-Step)

If the automatic script doesn't work, follow these steps:

### Step 1: Start Kafka (Terminal 1)

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
docker-compose up
```

**Wait until you see:** `[KafkaServer id=1] started`

---

### Step 2: Start Producer (Terminal 2)

Open a **new terminal** and run:

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run producer
```

**Expected output:**
```
🚀 Starting Cryptocurrency Price Producer...
✅ Connected to Kafka broker
📊 [BITCOIN] $43500.00 (2.50%)
📊 [ETHEREUM] $2280.00 (1.20%)
✅ Sent 5 messages to crypto_raw
```

---

### Step 3: Start Consumer (Terminal 3)

Open a **new terminal** and run:

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run consumer
```

**Expected output:**
```
🚀 Starting Cryptocurrency Stream Processor...
✅ Connected to Kafka broker
📈 [BITCOIN] $43500.00 | Change: -0.68% | Avg(60s): $43650.00
```

---

### Step 4: Start API Server (Terminal 4)

Open a **new terminal** and run:

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/backend"
npm run server
```

**Expected output:**
```
🚀 API Server running on http://localhost:5000
📡 WebSocket available on ws://localhost:5000
✅ Connected to Kafka broker
```

---

### Step 5: Start Frontend (Terminal 5)

Open a **new terminal** and run:

```bash
cd "/Users/siamhossain/Assignment/PROJECT SII/frontend"
npm run dev
```

**Expected output:**
```
  VITE v5.x.x  ready in 500 ms
  ➜  Local:   http://localhost:5173/
```

---

### Step 6: Open Dashboard

Open your browser to: **http://localhost:5173**

You should see:
- ✅ Real-time cryptocurrency prices
- ✅ Green "Connected" status
- ✅ Prices updating every 5 seconds
- ✅ Statistics dashboard

---

## 🛑 Stopping the System

### Automatic:
```bash
cd "/Users/siamhossain/Assignment/PROJECT SII"
./stop-all.sh
```

### Manual:
1. Press `Ctrl+C` in each terminal window (5 terminals)
2. Stop Docker:
   ```bash
   docker-compose down
   ```

---

## 🔧 Troubleshooting

### Problem: Port 5000 already in use

**Solution:**
```bash
lsof -ti:5000 | xargs kill -9
```

### Problem: Port 9092 already in use

**Solution:**
```bash
docker-compose down
lsof -ti:9092 | xargs kill -9
docker-compose up -d
```

### Problem: "Cannot connect to Kafka"

**Solution:**
1. Make sure Docker is running
2. Wait 30 seconds after starting docker-compose
3. Check Kafka is running:
   ```bash
   docker ps | grep kafka
   ```

### Problem: "WebSocket connection failed"

**Solution:**
- Make sure API Server (Terminal 4) is running
- Check http://localhost:5000/api/health

---

## ✅ Verification Checklist

- [ ] Docker containers running: `docker ps`
- [ ] Producer fetching prices (Terminal 2)
- [ ] Consumer processing data (Terminal 3)
- [ ] API Server responding (Terminal 4)
- [ ] Frontend loaded at http://localhost:5173
- [ ] Dashboard shows "Connected" status
- [ ] Prices updating every 5 seconds

---

## 📊 What You Should See

### Terminal 2 (Producer):
```
📊 [BITCOIN] $43500.00 (2.50%)
📊 [ETHEREUM] $2280.00 (1.20%)
✅ Sent 5 messages to crypto_raw
```

### Terminal 3 (Consumer):
```
📈 [BITCOIN] $43500.00 | Change: -0.68% | Avg(60s): $43650.00
🚀 ALERT: ETHEREUM SPIKE detected! 1.20%
```

### Terminal 4 (API Server):
```
📨 [BITCOIN] $43500.00 → Broadcasted to 1 clients
```

### Browser (http://localhost:5173):
- Live price cards with real-time updates
- Green "Connected" indicator
- Statistics showing active coins and messages
- Anomaly alerts when prices spike/drop

---

**🎉 You're all set! Enjoy your real-time crypto streaming system!**
