import dotenv from 'dotenv';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { readFileSync, existsSync } from 'fs';

// Load environment variables from parent directory
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
dotenv.config({ path: join(__dirname, '../../.env') });

// Check authentication method
const useSASL = process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD;

// Check for certificates - either from environment variables (Railway) or files (local)
const certsDir = join(__dirname, '../certs');
const hasCertFiles = existsSync(join(certsDir, 'ca.pem')) &&
    existsSync(join(certsDir, 'service.cert')) &&
    existsSync(join(certsDir, 'service.key'));
const hasCertEnvVars = process.env.KAFKA_SSL_CA &&
    process.env.KAFKA_SSL_CERT &&
    process.env.KAFKA_SSL_KEY;
const useCertAuth = hasCertFiles || hasCertEnvVars;

// CloudKarafka prefixes topics with username
const topicPrefix = process.env.KAFKA_TOPIC_PREFIX || '';

// Build SSL config based on authentication method
let sslConfig = false;
let saslConfig = null;

if (useCertAuth && !useSASL) {
    // mTLS (client certificate) authentication - for Aiven
    console.log('🔐 Using mTLS (client certificate) authentication');

    // Get certificates from env vars (Railway) or files (local)
    let ca, key, cert;
    if (hasCertEnvVars) {
        console.log('📄 Loading certificates from environment variables');
        // Replace escaped newlines with actual newlines (Railway escapes them)
        ca = process.env.KAFKA_SSL_CA.replace(/\\n/g, '\n');
        key = process.env.KAFKA_SSL_KEY.replace(/\\n/g, '\n');
        cert = process.env.KAFKA_SSL_CERT.replace(/\\n/g, '\n');
    } else {
        console.log('📄 Loading certificates from files');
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
    // SASL authentication - for Upstash, CloudKarafka, etc.
    console.log('🔐 Using SASL authentication');
    sslConfig = { rejectUnauthorized: false };
    saslConfig = {
        mechanism: process.env.KAFKA_SASL_MECHANISM || 'scram-sha-256',
        username: process.env.KAFKA_USERNAME,
        password: process.env.KAFKA_PASSWORD,
    };
} else {
    console.log('⚠️ No Kafka authentication configured - using local development mode');
}

export const config = {
    kafka: {
        broker: process.env.KAFKA_BROKER || 'localhost:9094',
        topicRaw: topicPrefix + (process.env.KAFKA_TOPIC_RAW || 'crypto_raw'),
        topicProcessed: topicPrefix + (process.env.KAFKA_TOPIC_PROCESSED || 'crypto_processed'),
        ssl: sslConfig,
        sasl: saslConfig,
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
        port: parseInt(process.env.PORT || process.env.API_PORT || '5001'),
        corsOrigin: process.env.CORS_ORIGIN || '*',
    },
};

export default config;
