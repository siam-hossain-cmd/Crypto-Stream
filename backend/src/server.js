import express from 'express';
import cors from 'cors';
import { WebSocketServer } from 'ws';
import { Kafka } from 'kafkajs';
import config from './config.js';

const app = express();

// Middleware
app.use(cors({ origin: config.api.corsOrigin }));
app.use(express.json());

// Store latest processed data
const latestData = new Map(); // coin -> latest processed message
const messageHistory = []; // Keep last 100 messages
const MAX_HISTORY = 100;

// Initialize Kafka consumer with optional SSL/SASL for cloud deployment
const kafkaConfig = {
    clientId: 'crypto-api-server',
    brokers: [config.kafka.broker],
};

// Add SSL/SASL if configured (for Upstash/cloud Kafka)
if (config.kafka.ssl) {
    kafkaConfig.ssl = config.kafka.ssl;
}
if (config.kafka.sasl) {
    kafkaConfig.sasl = config.kafka.sasl;
}

const kafka = new Kafka(kafkaConfig);

const consumer = kafka.consumer({ groupId: 'crypto-api-group' });

// REST API Endpoints

// Root route - API info
app.get('/', (req, res) => {
    res.json({
        name: 'Crypto Stream API',
        version: '1.0.0',
        description: 'Real-Time Cryptocurrency Price Streaming API',
        endpoints: {
            health: '/api/health',
            latest: '/api/latest',
            history: '/api/history',
            stats: '/api/stats',
        },
        frontend: 'https://crypto-stream-two.vercel.app',
        github: 'https://github.com/siam-hossain-cmd/Crypto-Stream',
    });
});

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
    const data = Array.from(latestData.values());
    res.json({
        count: data.length,
        data,
        timestamp: new Date().toISOString(),
    });
});

app.get('/api/latest/:coin', (req, res) => {
    const coin = req.params.coin.toLowerCase();
    const data = latestData.get(coin);

    if (!data) {
        return res.status(404).json({ error: 'Coin not found' });
    }

    res.json(data);
});

app.get('/api/history', (req, res) => {
    const limit = parseInt(req.query.limit) || 50;
    const coin = req.query.coin?.toLowerCase();

    let history = messageHistory;

    if (coin) {
        history = history.filter(msg => msg.coin === coin);
    }

    res.json({
        count: history.length,
        data: history.slice(-limit),
        timestamp: new Date().toISOString(),
    });
});

app.get('/api/stats', (req, res) => {
    const coins = Array.from(latestData.keys());
    const totalMessages = messageHistory.length;

    const stats = {
        total_coins: coins.length,
        coins,
        total_messages: totalMessages,
        latest_update: messageHistory.length > 0
            ? messageHistory[messageHistory.length - 1].timestamp
            : null,
    };

    res.json(stats);
});

// Start HTTP server
const server = app.listen(config.api.port, () => {
    console.log(`🚀 API Server running on http://localhost:${config.api.port}`);
    console.log(`📡 WebSocket available on ws://localhost:${config.api.port}`);
    console.log('\n📋 Available endpoints:');
    console.log(`   GET  /api/health          - Health check`);
    console.log(`   GET  /api/latest          - Latest data for all coins`);
    console.log(`   GET  /api/latest/:coin    - Latest data for specific coin`);
    console.log(`   GET  /api/history         - Message history (query: limit, coin)`);
    console.log(`   GET  /api/stats           - System statistics\n`);
});

// WebSocket Server
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
    console.log('🔌 New WebSocket client connected');

    // Send current data to new client
    ws.send(JSON.stringify({
        type: 'initial',
        data: Array.from(latestData.values()),
    }));

    ws.on('close', () => {
        console.log('🔌 WebSocket client disconnected');
    });
});

// Broadcast to all WebSocket clients
function broadcast(data) {
    wss.clients.forEach((client) => {
        if (client.readyState === 1) { // OPEN
            client.send(JSON.stringify(data));
        }
    });
}

// Consume processed messages and broadcast via WebSocket
async function startKafkaConsumer() {
    await consumer.connect();
    console.log('✅ Connected to Kafka broker');
    console.log(`📥 Consuming from: ${config.kafka.topicProcessed}\n`);

    await consumer.subscribe({ topic: config.kafka.topicProcessed, fromBeginning: false });

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            try {
                const data = JSON.parse(message.value.toString());

                // Update latest data
                latestData.set(data.coin, data);

                // Add to history
                messageHistory.push(data);
                if (messageHistory.length > MAX_HISTORY) {
                    messageHistory.shift();
                }

                // Broadcast to WebSocket clients
                broadcast({
                    type: 'update',
                    data,
                });

                console.log(`📨 [${data.coin.toUpperCase()}] $${data.price_usd.toFixed(2)} → Broadcasted to ${wss.clients.size} clients`);

            } catch (error) {
                console.error('❌ Error processing message:', error.message);
            }
        },
    });
}

// Graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down server...');
    await consumer.disconnect();
    server.close();
    process.exit(0);
});

// Start Kafka consumer
startKafkaConsumer().catch(console.error);
