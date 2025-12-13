# Apache Kafka Implementation - Code Documentation

## BSE2083 Assignment - Kafka Setup and Integration

---

## 1. Kafka Configuration (`config.js`)

This file centralizes all Kafka configuration including broker settings, SSL/mTLS authentication, and topic names.

```javascript
import dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { readFileSync, existsSync } from 'fs';

// Load environment variables
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
dotenv.config({ path: join(__dirname, '../../.env') });

// Check authentication method
const useSASL = process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD;

// Check for certificates - either from environment variables or files
const certsDir = join(__dirname, '../certs');
const hasCertFiles = existsSync(join(certsDir, 'ca.pem')) &&
    existsSync(join(certsDir, 'service.cert')) &&
    existsSync(join(certsDir, 'service.key'));
const hasCertEnvVars = process.env.KAFKA_SSL_CA && 
    process.env.KAFKA_SSL_CERT && 
    process.env.KAFKA_SSL_KEY;
const useCertAuth = hasCertFiles || hasCertEnvVars;

// Build SSL config based on authentication method
let sslConfig = false;
let saslConfig = null;

if (useCertAuth && !useSASL) {
    // mTLS (client certificate) authentication - for Aiven Kafka
    console.log('🔐 Using mTLS (client certificate) authentication');
    
    let ca, key, cert;
    if (hasCertEnvVars) {
        // Load from environment variables (cloud deployment)
        ca = process.env.KAFKA_SSL_CA.replace(/\\n/g, '\n');
        key = process.env.KAFKA_SSL_KEY.replace(/\\n/g, '\n');
        cert = process.env.KAFKA_SSL_CERT.replace(/\\n/g, '\n');
    } else {
        // Load from certificate files (local development)
        ca = readFileSync(join(certsDir, 'ca.pem'), 'utf-8');
        key = readFileSync(join(certsDir, 'service.key'), 'utf-8');
        cert = readFileSync(join(certsDir, 'service.cert'), 'utf-8');
    }
    
    sslConfig = {
        rejectUnauthorized: true,
        ca: [ca],
        key: key,
        cert: cert,
    };
} else if (useSASL) {
    // SASL authentication - for other cloud providers
    sslConfig = { rejectUnauthorized: false };
    saslConfig = {
        mechanism: process.env.KAFKA_SASL_MECHANISM || 'scram-sha-256',
        username: process.env.KAFKA_USERNAME,
        password: process.env.KAFKA_PASSWORD,
    };
}

export const config = {
    kafka: {
        broker: process.env.KAFKA_BROKER || 'localhost:9094',
        topicRaw: 'crypto_raw',
        topicProcessed: 'crypto_processed',
        ssl: sslConfig,
        sasl: saslConfig,
    },
    producer: {
        apiUrl: 'https://api.coingecko.com/api/v3',
        fetchInterval: 30000, // 30 seconds
        coins: ['bitcoin', 'ethereum', 'cardano', 'solana', 'polkadot'],
    },
    consumer: {
        windowSize: 60000, // 60 second sliding window
        spikeThreshold: 1.0, // 1% spike threshold
        dropThreshold: 1.0, // 1% drop threshold
    },
    api: {
        port: parseInt(process.env.PORT || '5001'),
    },
};
```

---

## 2. Kafka Producer (`producer.js`)

The Producer fetches cryptocurrency prices from CoinGecko API and publishes them to the `crypto_raw` Kafka topic.

```javascript
import { Kafka } from 'kafkajs';
import axios from 'axios';
import config from './config.js';

// Initialize Kafka client with SSL/SASL configuration
const kafkaConfig = {
    clientId: 'crypto-producer',
    brokers: [config.kafka.broker],
    retry: {
        initialRetryTime: 100,
        retries: 8,
    },
};

// Add SSL configuration if using cloud Kafka
if (config.kafka.ssl) {
    kafkaConfig.ssl = config.kafka.ssl;
}
if (config.kafka.sasl) {
    kafkaConfig.sasl = config.kafka.sasl;
}

const kafka = new Kafka(kafkaConfig);
const producer = kafka.producer();

// Fetch cryptocurrency prices from CoinGecko API
async function fetchCryptoPrices() {
    const coins = config.producer.coins.join(',');
    const url = `${config.producer.apiUrl}/simple/price?ids=${coins}&vs_currencies=usd&include_24hr_change=true`;
    
    try {
        const response = await axios.get(url);
        const messages = [];
        const timestamp = new Date().toISOString();
        
        // Transform API response into Kafka messages
        for (const [coin, priceData] of Object.entries(response.data)) {
            const message = {
                coin,
                price_usd: priceData.usd,
                change_24h: priceData.usd_24h_change,
                timestamp,
                source: 'coingecko',
            };
            
            messages.push({
                key: coin,  // Partition key ensures ordering per coin
                value: JSON.stringify(message),
            });
            
            console.log(`📊 [${coin.toUpperCase()}] $${priceData.usd.toFixed(2)}`);
        }
        
        // Publish messages to Kafka topic
        await producer.send({
            topic: config.kafka.topicRaw,
            messages,
        });
        
        console.log(`✅ Sent ${messages.length} messages to ${config.kafka.topicRaw}`);
        
    } catch (error) {
        console.error('❌ Error fetching prices:', error.message);
    }
}

// Main function to start the producer
async function run() {
    console.log('🚀 Starting Cryptocurrency Price Producer...\n');
    console.log(`📡 API: ${config.producer.apiUrl}`);
    console.log(`🪙  Coins: ${config.producer.coins.join(', ')}`);
    console.log(`⏱️  Interval: ${config.producer.fetchInterval}ms`);
    console.log(`📤 Topic: ${config.kafka.topicRaw}\n`);
    
    await producer.connect();
    console.log('✅ Connected to Kafka broker\n');
    
    // Fetch immediately, then on interval
    await fetchCryptoPrices();
    setInterval(fetchCryptoPrices, config.producer.fetchInterval);
}

// Graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down producer...');
    await producer.disconnect();
    process.exit(0);
});

run().catch(console.error);
```

---

## 3. Kafka Consumer (`consumer.js`)

The Consumer reads from `crypto_raw`, processes data with sliding window aggregation and anomaly detection, then publishes to `crypto_processed`.

```javascript
import { Kafka } from 'kafkajs';
import config from './config.js';

// Initialize Kafka client
const kafkaConfig = {
    clientId: 'crypto-consumer',
    brokers: [config.kafka.broker],
};

if (config.kafka.ssl) {
    kafkaConfig.ssl = config.kafka.ssl;
}
if (config.kafka.sasl) {
    kafkaConfig.sasl = config.kafka.sasl;
}

const kafka = new Kafka(kafkaConfig);
const consumer = kafka.consumer({ groupId: 'crypto-processing-group' });
const producer = kafka.producer();

// Sliding window data structure for each coin
const priceHistory = new Map(); // coin -> [{price, timestamp}]
const lastPrices = new Map();   // coin -> last price

// Clean old data from sliding window
function cleanOldData(coin, currentTime) {
    const history = priceHistory.get(coin) || [];
    const cutoffTime = currentTime - config.consumer.windowSize;
    const filtered = history.filter(entry => entry.timestamp > cutoffTime);
    priceHistory.set(coin, filtered);
    return filtered;
}

// Calculate average price over sliding window
function calculateAverage(history) {
    if (history.length === 0) return 0;
    const sum = history.reduce((acc, entry) => acc + entry.price, 0);
    return sum / history.length;
}

// Detect price anomalies (spikes and drops)
function detectAnomaly(currentPrice, previousPrice) {
    if (!previousPrice) return null;
    
    const changePercent = ((currentPrice - previousPrice) / previousPrice) * 100;
    
    if (changePercent >= config.consumer.spikeThreshold) {
        return { type: 'spike', change: changePercent };
    } else if (changePercent <= -config.consumer.dropThreshold) {
        return { type: 'drop', change: changePercent };
    }
    return null;
}

// Process incoming message
async function processMessage(message) {
    const data = JSON.parse(message.value.toString());
    const currentTime = Date.now();
    const coin = data.coin;
    const price = data.price_usd;
    
    // Add to sliding window
    const history = priceHistory.get(coin) || [];
    history.push({ price, timestamp: currentTime });
    priceHistory.set(coin, history);
    
    // Clean old data
    const cleanedHistory = cleanOldData(coin, currentTime);
    
    // Calculate metrics
    const avgPrice = calculateAverage(cleanedHistory);
    const previousPrice = lastPrices.get(coin);
    const changePercent = previousPrice 
        ? ((price - previousPrice) / previousPrice) * 100 
        : 0;
    
    // Detect anomalies
    const anomaly = detectAnomaly(price, previousPrice);
    
    // Update last price
    lastPrices.set(coin, price);
    
    // Create enriched message
    const enrichedData = {
        coin,
        price_usd: price,
        previous_price: previousPrice || null,
        change_pct: changePercent,
        avg_price_60s: avgPrice,
        window_size: cleanedHistory.length,
        alert: anomaly?.type || null,
        alert_change: anomaly?.change || null,
        timestamp: data.timestamp,
        processed_at: new Date().toISOString(),
    };
    
    // Log processing
    if (anomaly) {
        const emoji = anomaly.type === 'spike' ? '🚀' : '⚠️';
        console.log(`${emoji} [${coin.toUpperCase()}] ${anomaly.type.toUpperCase()}: ${anomaly.change.toFixed(2)}%`);
    } else {
        console.log(`📈 [${coin.toUpperCase()}] $${price.toFixed(2)} (avg: $${avgPrice.toFixed(2)})`);
    }
    
    // Publish enriched data to processed topic
    await producer.send({
        topic: config.kafka.topicProcessed,
        messages: [{
            key: coin,
            value: JSON.stringify(enrichedData),
        }],
    });
}

// Main function
async function run() {
    console.log('🚀 Starting Cryptocurrency Stream Processor...\n');
    console.log(`📥 Consuming from: ${config.kafka.topicRaw}`);
    console.log(`📤 Publishing to: ${config.kafka.topicProcessed}`);
    console.log(`⏱️  Window size: ${config.consumer.windowSize}ms`);
    console.log(`📊 Spike threshold: ${config.consumer.spikeThreshold}%`);
    console.log(`📊 Drop threshold: ${config.consumer.dropThreshold}%\n`);
    
    await producer.connect();
    await consumer.connect();
    console.log('✅ Connected to Kafka broker\n');
    
    await consumer.subscribe({ 
        topic: config.kafka.topicRaw, 
        fromBeginning: false 
    });
    
    await consumer.run({
        eachMessage: async ({ message }) => {
            await processMessage(message);
        },
    });
}

// Graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down consumer...');
    await consumer.disconnect();
    await producer.disconnect();
    process.exit(0);
});

run().catch(console.error);
```

---

## 4. API Server (`server.js`)

The API Server consumes from `crypto_processed` and broadcasts real-time updates via WebSocket.

```javascript
import express from 'express';
import { createServer } from 'http';
import { WebSocketServer } from 'ws';
import cors from 'cors';
import { Kafka } from 'kafkajs';
import config from './config.js';

const app = express();
app.use(cors());
app.use(express.json());

const server = createServer(app);
const wss = new WebSocketServer({ server });

// Data storage
const latestData = new Map();  // coin -> latest data
const messageHistory = [];     // All messages

// Initialize Kafka
const kafkaConfig = {
    clientId: 'crypto-api-server',
    brokers: [config.kafka.broker],
};

if (config.kafka.ssl) {
    kafkaConfig.ssl = config.kafka.ssl;
}
if (config.kafka.sasl) {
    kafkaConfig.sasl = config.kafka.sasl;
}

const kafka = new Kafka(kafkaConfig);
const consumer = kafka.consumer({ groupId: 'crypto-api-group' });

// Broadcast to all WebSocket clients
function broadcast(data) {
    wss.clients.forEach((client) => {
        if (client.readyState === 1) { // OPEN
            client.send(JSON.stringify({ type: 'update', data }));
        }
    });
}

// WebSocket connection handler
wss.on('connection', (ws) => {
    console.log('🔌 New WebSocket client connected');
    
    // Send current state to new client
    ws.send(JSON.stringify({
        type: 'initial',
        data: Array.from(latestData.values()),
    }));
    
    ws.on('close', () => {
        console.log('🔌 WebSocket client disconnected');
    });
});

// REST API Endpoints
app.get('/api/health', (req, res) => {
    res.json({
        status: 'healthy',
        timestamp: new Date().toISOString(),
        kafka: {
            broker: config.kafka.broker,
            topicProcessed: config.kafka.topicProcessed,
        },
    });
});

app.get('/api/latest', (req, res) => {
    res.json({
        count: latestData.size,
        data: Array.from(latestData.values()),
    });
});

app.get('/api/latest/:coin', (req, res) => {
    const coin = req.params.coin.toLowerCase();
    const data = latestData.get(coin);
    if (data) {
        res.json(data);
    } else {
        res.status(404).json({ error: 'Coin not found' });
    }
});

app.get('/api/history', (req, res) => {
    const limit = parseInt(req.query.limit) || 100;
    const coin = req.query.coin?.toLowerCase();
    
    let history = messageHistory;
    if (coin) {
        history = history.filter(m => m.coin === coin);
    }
    
    res.json({
        count: history.length,
        data: history.slice(-limit),
    });
});

app.get('/api/stats', (req, res) => {
    res.json({
        total_coins: latestData.size,
        coins: Array.from(latestData.keys()),
        total_messages: messageHistory.length,
        latest_update: messageHistory[messageHistory.length - 1]?.timestamp || null,
    });
});

// Start Kafka consumer
async function startKafkaConsumer() {
    await consumer.connect();
    console.log('✅ Connected to Kafka broker');
    console.log(`📥 Consuming from: ${config.kafka.topicProcessed}\n`);
    
    await consumer.subscribe({ 
        topic: config.kafka.topicProcessed, 
        fromBeginning: false 
    });
    
    await consumer.run({
        eachMessage: async ({ message }) => {
            const data = JSON.parse(message.value.toString());
            
            // Update latest data
            latestData.set(data.coin, data);
            
            // Add to history
            messageHistory.push(data);
            if (messageHistory.length > 1000) {
                messageHistory.shift();
            }
            
            // Broadcast to WebSocket clients
            broadcast(data);
            
            console.log(`📨 [${data.coin.toUpperCase()}] $${data.price_usd.toFixed(2)} → Broadcasted`);
        },
    });
}

// Start server
server.listen(config.api.port, () => {
    console.log(`🚀 API Server running on http://localhost:${config.api.port}`);
    console.log(`📡 WebSocket available on ws://localhost:${config.api.port}\n`);
    console.log('📋 Available endpoints:');
    console.log('   GET  /api/health   - Health check');
    console.log('   GET  /api/latest   - Latest data');
    console.log('   GET  /api/history  - Message history');
    console.log('   GET  /api/stats    - System statistics\n');
    
    startKafkaConsumer().catch(console.error);
});
```

---

## 5. Docker Compose - Local Kafka Setup (`docker-compose.yml`)

For local development, Kafka runs in Docker containers:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: crypto-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: crypto-kafka
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9094,PLAINTEXT_INTERNAL://kafka:9093
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
    ports:
      - "9094:9092"
```

---

## 6. Environment Configuration (`.env`)

```bash
# Kafka Configuration (Aiven Cloud)
KAFKA_BROKER=kafka-18cf42ae-siamhossain00300-238a.l.aivencloud.com:27511
KAFKA_TOPIC_RAW=crypto_raw
KAFKA_TOPIC_PROCESSED=crypto_processed

# Producer Configuration
COINGECKO_API_URL=https://api.coingecko.com/api/v3
FETCH_INTERVAL_MS=30000
COINS=bitcoin,ethereum,cardano,solana,polkadot

# Consumer Configuration
WINDOW_SIZE_MS=60000
SPIKE_THRESHOLD_PERCENT=1.0
DROP_THRESHOLD_PERCENT=1.0

# API Server Configuration
API_PORT=5001
```

---

## Summary

| Component | File | Purpose |
|-----------|------|---------|
| **Config** | `config.js` | Centralizes Kafka connection settings |
| **Producer** | `producer.js` | Fetches prices → publishes to `crypto_raw` |
| **Consumer** | `consumer.js` | Processes data → publishes to `crypto_processed` |
| **API Server** | `server.js` | Serves REST API + WebSocket broadcasts |
| **Docker** | `docker-compose.yml` | Local Kafka infrastructure |

---

**End of Code Documentation**
