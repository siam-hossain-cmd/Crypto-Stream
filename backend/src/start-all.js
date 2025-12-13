/**
 * Combined Startup Script for Render Deployment
 * Runs Producer, Consumer, and API Server in a single process
 */

import { fork } from 'child_process';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

console.log('🚀 Starting Crypto Stream Backend (All Services)...\n');

// Start all services
const services = [
    { name: 'Producer', script: 'producer.js' },
    { name: 'Consumer', script: 'consumer.js' },
    { name: 'Server', script: 'server.js' },
];

const processes = [];

services.forEach(({ name, script }) => {
    const scriptPath = join(__dirname, script);
    console.log(`📦 Starting ${name}...`);

    const child = fork(scriptPath, [], {
        stdio: 'inherit',
    });

    child.on('error', (err) => {
        console.error(`❌ ${name} error:`, err.message);
    });

    child.on('exit', (code) => {
        console.log(`⚠️ ${name} exited with code ${code}`);
    });

    processes.push({ name, process: child });
});

// Graceful shutdown
process.on('SIGINT', () => {
    console.log('\n🛑 Shutting down all services...');
    processes.forEach(({ name, process }) => {
        console.log(`  Stopping ${name}...`);
        process.kill('SIGINT');
    });
    process.exit(0);
});

process.on('SIGTERM', () => {
    console.log('\n🛑 Received SIGTERM, shutting down...');
    processes.forEach(({ name, process }) => {
        process.kill('SIGTERM');
    });
    process.exit(0);
});

console.log('\n✅ All services started!\n');
