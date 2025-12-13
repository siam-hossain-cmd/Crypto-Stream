import { Kafka } from 'kafkajs';
import config from './config.js';

// Initialize Kafka client with optional SSL/SASL for cloud deployment
const kafkaConfig = {
    clientId: 'crypto-consumer',
    brokers: [config.kafka.broker],
    retry: {
        initialRetryTime: 100,
        retries: 8,
    },
};

// Add SSL/SASL if configured (for Upstash/cloud Kafka)
if (config.kafka.ssl) {
    kafkaConfig.ssl = config.kafka.ssl;
}
if (config.kafka.sasl) {
    kafkaConfig.sasl = config.kafka.sasl;
}

const kafka = new Kafka(kafkaConfig);

const consumer = kafka.consumer({ groupId: 'crypto-processing-group' });
const producer = kafka.producer();

// Store price history for sliding window analysis
const priceHistory = new Map(); // coin -> array of {price, timestamp}

// Clean old data from sliding window
function cleanOldData(coin, currentTime) {
    if (!priceHistory.has(coin)) {
        priceHistory.set(coin, []);
    }

    const history = priceHistory.get(coin);
    const cutoffTime = currentTime - config.consumer.windowSize;

    // Remove entries older than window size
    const filtered = history.filter(entry => entry.timestamp > cutoffTime);
    priceHistory.set(coin, filtered);

    return filtered;
}

// Calculate average price over window
function calculateAverage(history) {
    if (history.length === 0) return null;
    const sum = history.reduce((acc, entry) => acc + entry.price, 0);
    return sum / history.length;
}

// Detect anomalies (spikes and drops)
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
    try {
        const data = JSON.parse(message.value.toString());
        const { coin, price_usd, timestamp } = data;

        const currentTime = new Date(timestamp).getTime();

        // Clean old data and get current window
        const history = cleanOldData(coin, currentTime);

        // Get previous price (most recent in history)
        const previousPrice = history.length > 0 ? history[history.length - 1].price : null;

        // Add current price to history
        history.push({ price: price_usd, timestamp: currentTime });
        priceHistory.set(coin, history);

        // Calculate metrics
        const avgPrice = calculateAverage(history);
        const anomaly = detectAnomaly(price_usd, previousPrice);

        // Create processed message
        const processedData = {
            coin,
            price_usd,
            previous_price: previousPrice,
            change_pct: previousPrice ? ((price_usd - previousPrice) / previousPrice) * 100 : 0,
            avg_price_60s: avgPrice,
            window_size: history.length,
            alert: anomaly ? anomaly.type : null,
            alert_change: anomaly ? anomaly.change : null,
            timestamp,
            processed_at: new Date().toISOString(),
        };

        // Log processing
        const changeSymbol = processedData.change_pct > 0 ? '📈' : processedData.change_pct < 0 ? '📉' : '➡️';
        console.log(`${changeSymbol} [${coin.toUpperCase()}] $${price_usd.toFixed(2)} | Change: ${processedData.change_pct.toFixed(2)}% | Avg(60s): $${avgPrice?.toFixed(2) || 'N/A'} | Window: ${history.length}`);

        if (anomaly) {
            const alertSymbol = anomaly.type === 'spike' ? '🚀' : '⚠️';
            console.log(`${alertSymbol} ALERT: ${coin.toUpperCase()} ${anomaly.type.toUpperCase()} detected! ${anomaly.change.toFixed(2)}%`);
        }

        // Publish to processed topic
        await producer.send({
            topic: config.kafka.topicProcessed,
            messages: [{
                key: coin,
                value: JSON.stringify(processedData),
            }],
        });

    } catch (error) {
        console.error('❌ Error processing message:', error.message);
    }
}

// Main consumer loop
async function startConsumer() {
    console.log('🚀 Starting Cryptocurrency Stream Processor...\n');
    console.log(`📥 Consuming from: ${config.kafka.topicRaw}`);
    console.log(`📤 Publishing to: ${config.kafka.topicProcessed}`);
    console.log(`⏱️  Window size: ${config.consumer.windowSize}ms (${config.consumer.windowSize / 1000}s)`);
    console.log(`📊 Spike threshold: ${config.consumer.spikeThreshold}%`);
    console.log(`📊 Drop threshold: ${config.consumer.dropThreshold}%\n`);

    await consumer.connect();
    await producer.connect();
    console.log('✅ Connected to Kafka broker\n');

    await consumer.subscribe({ topic: config.kafka.topicRaw, fromBeginning: false });

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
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

// Start the consumer
startConsumer().catch(console.error);
