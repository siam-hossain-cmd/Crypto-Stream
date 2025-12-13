import dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

// Load environment variables from parent directory
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
dotenv.config({ path: join(__dirname, '../../.env') });

// Check if we're using cloud Kafka (CloudKarafka, Upstash, etc.)
const isCloudKafka = process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD;

// CloudKarafka prefixes topics with username
const topicPrefix = process.env.KAFKA_TOPIC_PREFIX || '';

export const config = {
    kafka: {
        broker: process.env.KAFKA_BROKER || 'localhost:9094',
        // CloudKarafka requires topic prefix (username)
        topicRaw: topicPrefix + (process.env.KAFKA_TOPIC_RAW || 'crypto_raw'),
        topicProcessed: topicPrefix + (process.env.KAFKA_TOPIC_PROCESSED || 'crypto_processed'),
        // Cloud Kafka SSL/SASL settings
        ssl: isCloudKafka,
        sasl: isCloudKafka ? {
            mechanism: process.env.KAFKA_SASL_MECHANISM || 'scram-sha-256',
            username: process.env.KAFKA_USERNAME,
            password: process.env.KAFKA_PASSWORD,
        } : null,
    },
    producer: {
        apiUrl: process.env.COINGECKO_API_URL || 'https://api.coingecko.com/api/v3',
        fetchInterval: parseInt(process.env.FETCH_INTERVAL_MS || '30000'),
        coins: (process.env.COINS || 'bitcoin,ethereum,cardano,solana,polkadot').split(','),
    },
    consumer: {
        windowSize: parseInt(process.env.WINDOW_SIZE_MS || '60000'),
        spikeThreshold: parseFloat(process.env.SPIKE_THRESHOLD_PERCENT || '1.0'),
        dropThreshold: parseFloat(process.env.DROP_THRESHOLD_PERCENT || '1.0'),
    },
    api: {
        port: parseInt(process.env.API_PORT || '5001'),
        corsOrigin: process.env.CORS_ORIGIN || 'http://localhost:5173',
    },
};

export default config;
