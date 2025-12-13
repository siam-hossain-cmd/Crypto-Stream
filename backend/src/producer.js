import { Kafka } from 'kafkajs';
import axios from 'axios';
import config from './config.js';

// Initialize Kafka client with optional SSL/SASL for cloud deployment
const kafkaConfig = {
    clientId: 'crypto-producer',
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

const producer = kafka.producer();

// Fetch cryptocurrency prices from CoinGecko API
async function fetchCryptoPrices() {
    try {
        const coinsParam = config.producer.coins.join(',');
        const url = `${config.producer.apiUrl}/simple/price?ids=${coinsParam}&vs_currencies=usd&include_24hr_change=true`;

        const response = await axios.get(url);
        const data = response.data;

        const messages = [];
        const timestamp = new Date().toISOString();

        for (const [coin, priceData] of Object.entries(data)) {
            if (priceData.usd) {
                const message = {
                    coin,
                    price_usd: priceData.usd,
                    change_24h: priceData.usd_24h_change || 0,
                    timestamp,
                    source: 'coingecko',
                };

                messages.push({
                    key: coin,
                    value: JSON.stringify(message),
                });

                console.log(`📊 [${coin.toUpperCase()}] $${priceData.usd.toFixed(2)} (${priceData.usd_24h_change?.toFixed(2)}%)`);
            }
        }

        return messages;
    } catch (error) {
        console.error('❌ Error fetching crypto prices:', error.message);
        return [];
    }
}

// Send messages to Kafka
async function sendToKafka(messages) {
    if (messages.length === 0) return;

    try {
        await producer.send({
            topic: config.kafka.topicRaw,
            messages,
        });
        console.log(`✅ Sent ${messages.length} messages to ${config.kafka.topicRaw}\n`);
    } catch (error) {
        console.error('❌ Error sending to Kafka:', error.message);
    }
}

// Main producer loop
async function startProducer() {
    console.log('🚀 Starting Cryptocurrency Price Producer...\n');
    console.log(`📡 API: ${config.producer.apiUrl}`);
    console.log(`🪙  Coins: ${config.producer.coins.join(', ')}`);
    console.log(`⏱️  Interval: ${config.producer.fetchInterval}ms`);
    console.log(`📤 Topic: ${config.kafka.topicRaw}\n`);

    await producer.connect();
    console.log('✅ Connected to Kafka broker\n');

    // Fetch and send immediately
    const messages = await fetchCryptoPrices();
    await sendToKafka(messages);

    // Then continue on interval
    setInterval(async () => {
        const messages = await fetchCryptoPrices();
        await sendToKafka(messages);
    }, config.producer.fetchInterval);
}

// Graceful shutdown
process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down producer...');
    await producer.disconnect();
    process.exit(0);
});

// Start the producer
startProducer().catch(console.error);
