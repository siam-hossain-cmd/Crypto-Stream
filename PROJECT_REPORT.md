# Real-Time Cryptocurrency Price Streaming and Analysis System

## Software Integration and Improvement
### BSE2083 Assignment Project Report

---

**Project Title:** Real-Time Cryptocurrency Price Streaming and Analysis System  
**Author:** Siam Hossain  
**Date:** December 2025  
**Course:** Software Integration and Improvement  

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Introduction](#2-introduction)
3. [System Design and Architecture](#3-system-design-and-architecture)
4. [Apache Kafka Architecture](#4-apache-kafka-architecture)
5. [Component Implementation](#5-component-implementation)
6. [Integration Workflow](#6-integration-workflow)
7. [Improvement Techniques](#7-improvement-techniques)
8. [Visual Dashboard](#8-visual-dashboard)
9. [Testing and Verification](#9-testing-and-verification)
10. [Conclusion](#10-conclusion)
11. [References](#11-references)

---

## 1. Executive Summary

This report presents the design and implementation of a **Real-Time Cryptocurrency Price Streaming and Analysis System** built using Apache Kafka as the central message broker. The system demonstrates advanced software integration concepts by connecting multiple independent services through a publish-subscribe architecture to provide live cryptocurrency price monitoring, stream processing, anomaly detection, and real-time visualization.

The project successfully integrates:
- **External API Integration**: CoinGecko cryptocurrency pricing API
- **Message Broker**: Apache Kafka with Zookeeper coordination
- **Backend Services**: Producer, Consumer, and API Server components
- **Frontend Dashboard**: React-based real-time visualization interface

**Key Achievements:**
- Real-time price streaming with 5-second update intervals
- Sliding window aggregation for 60-second price averaging
- Anomaly detection for price spikes and drops (>1% threshold)
- WebSocket-powered live dashboard with interactive charts
- Error handling and automatic reconnection mechanisms

---

## 2. Introduction

### 2.1 Problem Statement

The cryptocurrency market operates 24/7, with prices fluctuating rapidly across global exchanges. Traders, analysts, and automated systems require real-time access to accurate price data to make informed decisions. Traditional polling-based systems introduce latency and cannot scale efficiently to monitor multiple assets simultaneously.

### 2.2 Project Objectives

This project addresses these challenges by implementing a message-driven streaming architecture:

1. **Apply core principles of software integration** using Apache Kafka as a message broker
2. **Build Kafka producers and consumers** using Node.js with the KafkaJS library
3. **Design a publish-subscribe architecture** for real-time stream processing
4. **Implement improvement techniques** including data transformation, aggregation, filtering, and anomaly detection
5. **Create a visual dashboard** for real-time monitoring and analysis

### 2.3 Project Scope

| Component | Technology | Description |
|-----------|------------|-------------|
| Message Broker | Apache Kafka + Zookeeper | Distributed event streaming platform |
| Producer | Node.js + KafkaJS | Fetches cryptocurrency prices from external API |
| Consumer | Node.js + KafkaJS | Processes, enriches, and analyzes price data |
| API Server | Express.js + WebSocket | Serves REST API and broadcasts real-time updates |
| Dashboard | React + Vite | Interactive visualization interface |
| Infrastructure | Docker Compose | Container orchestration for Kafka cluster |

---

## 3. System Design and Architecture

### 3.1 High-Level Architecture

The system follows a **layered microservices architecture** where each component has a single responsibility and communicates through Kafka topics:

```
┌─────────────────┐      ┌─────────────────┐      ┌─────────────────┐
│   EXTERNAL API  │      │  KAFKA CLUSTER  │      │    FRONTEND     │
│   (CoinGecko)   │      │   (Zookeeper    │      │  (React + Vite) │
│                 │      │    + Broker)    │      │                 │
└────────┬────────┘      └────────┬────────┘      └────────┬────────┘
         │                        │                        │
         │ HTTP GET               │ Topics                 │ WebSocket
         ▼                        ▼                        ▼
┌─────────────────┐      ┌─────────────────┐      ┌─────────────────┐
│    PRODUCER     │ ───► │   crypto_raw    │      │   API SERVER    │
│                 │      │   topic         │      │  (Express + WS) │
└─────────────────┘      └────────┬────────┘      └────────┬────────┘
                                  │                        ▲
                                  ▼                        │
                         ┌─────────────────┐      ┌────────┴────────┐
                         │    CONSUMER     │ ───► │ crypto_processed│
                         │ (Stream Proc.)  │      │     topic       │
                         └─────────────────┘      └─────────────────┘
```

### 3.2 Data Flow

The system implements a **three-stage data pipeline**:

1. **Data Ingestion (Producer → crypto_raw)**
   - Fetches live cryptocurrency prices from CoinGecko API
   - Validates and structures raw price data
   - Publishes to the `crypto_raw` Kafka topic

2. **Stream Processing (crypto_raw → Consumer → crypto_processed)**
   - Consumes raw price messages
   - Applies sliding window aggregation
   - Detects anomalies (price spikes/drops)
   - Enriches data with calculated metrics
   - Publishes to the `crypto_processed` topic

3. **Real-Time Delivery (crypto_processed → API Server → Dashboard)**
   - Consumes processed messages
   - Caches latest data for REST API
   - Broadcasts updates via WebSocket
   - Dashboard receives and displays real-time updates

### 3.3 Technology Stack

| Layer | Technology | Version | Purpose |
|-------|------------|---------|---------|
| Infrastructure | Docker | Latest | Container runtime |
| Infrastructure | Docker Compose | 3.8 | Multi-container orchestration |
| Messaging | Apache Kafka | 7.5.0 (Confluent) | Event streaming platform |
| Coordination | Zookeeper | 7.5.0 (Confluent) | Kafka cluster coordination |
| Backend | Node.js | 18+ | JavaScript runtime |
| Kafka Client | KafkaJS | Latest | Kafka client library |
| HTTP Client | Axios | Latest | API requests |
| Web Framework | Express.js | Latest | REST API server |
| WebSocket | ws | Latest | Real-time communication |
| Frontend | React | 18 | UI library |
| Build Tool | Vite | Latest | Frontend build tool |
| Charting | Recharts | Latest | Data visualization |

---

## 4. Apache Kafka Architecture

### 4.1 Overview of Apache Kafka

Apache Kafka is a distributed event streaming platform designed for high-throughput, fault-tolerant, publish-subscribe messaging. It operates on a **log-based architecture** where messages are persisted to disk and can be replayed.

### 4.2 Core Concepts

```
┌────────────────────────────────────────────────────────────────────┐
│                        KAFKA CLUSTER                                │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │                      ZOOKEEPER (Port 2181)                    │  │
│  │           Manages cluster metadata and coordination           │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                 │                                   │
│                                 ▼                                   │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │                    KAFKA BROKER (Port 9092)                   │  │
│  │                                                               │  │
│  │  ┌─────────────────────┐    ┌─────────────────────┐          │  │
│  │  │   Topic:            │    │   Topic:            │          │  │
│  │  │   crypto_raw        │    │   crypto_processed  │          │  │
│  │  │   ┌───────────────┐ │    │   ┌───────────────┐ │          │  │
│  │  │   │  Partition 0  │ │    │   │  Partition 0  │ │          │  │
│  │  │   │  ┌─┬─┬─┬─┬─┐  │ │    │   │  ┌─┬─┬─┬─┬─┐  │ │          │  │
│  │  │   │  │0│1│2│3│4│  │ │    │   │  │0│1│2│3│4│  │ │          │  │
│  │  │   │  └─┴─┴─┴─┴─┘  │ │    │   │  └─┴─┴─┴─┴─┘  │ │          │  │
│  │  │   └───────────────┘ │    │   └───────────────┘ │          │  │
│  │  └─────────────────────┘    └─────────────────────┘          │  │
│  └──────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────┘
```

**Key Concepts:**

| Concept | Description |
|---------|-------------|
| **Broker** | Server that stores and serves messages |
| **Topic** | Named category/feed of messages |
| **Partition** | Ordered, immutable sequence of messages within a topic |
| **Producer** | Application that publishes messages to topics |
| **Consumer** | Application that reads messages from topics |
| **Consumer Group** | Set of consumers that jointly process messages |
| **Offset** | Unique identifier for each message within a partition |

### 4.3 Project Kafka Configuration

The project uses a single-broker Kafka cluster deployed via Docker Compose:

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9094,PLAINTEXT_INTERNAL://kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
    ports:
      - "9094:9092"
```

### 4.4 Topic Design

| Topic Name | Purpose | Key | Message Type |
|------------|---------|-----|--------------|
| `crypto_raw` | Raw price data from API | Coin name (e.g., "bitcoin") | Raw price message |
| `crypto_processed` | Enriched, analyzed data | Coin name | Processed message with metrics |

**Message Ordering**: Using the coin name as the partition key ensures all messages for the same cryptocurrency are processed in order.

---

## 5. Component Implementation

### 5.1 Producer Service

**File**: `backend/src/producer.js`

The Producer service is responsible for fetching cryptocurrency prices from the CoinGecko public API and publishing them to the `crypto_raw` Kafka topic.

**Key Implementation Details:**

```javascript
// Kafka Client Initialization
const kafka = new Kafka({
    clientId: 'crypto-producer',
    brokers: [config.kafka.broker],
    retry: {
        initialRetryTime: 100,
        retries: 8,
    },
});

// Fetch prices from CoinGecko API
async function fetchCryptoPrices() {
    const url = `${apiUrl}/simple/price?ids=${coins}&vs_currencies=usd&include_24hr_change=true`;
    const response = await axios.get(url);
    
    // Transform API response into Kafka messages
    for (const [coin, priceData] of Object.entries(response.data)) {
        messages.push({
            key: coin,  // Partition key for ordering
            value: JSON.stringify({
                coin,
                price_usd: priceData.usd,
                change_24h: priceData.usd_24h_change,
                timestamp: new Date().toISOString(),
                source: 'coingecko',
            }),
        });
    }
}

// Publish to Kafka
await producer.send({
    topic: 'crypto_raw',
    messages,
});
```

**Producer Configuration:**
- **Fetch Interval**: 5 seconds (configurable)
- **Tracked Coins**: Bitcoin, Ethereum, Cardano, Solana, Polkadot
- **Retry Strategy**: Exponential backoff (8 retries, starting at 100ms)
- **Error Handling**: Network failures logged, operation continues

### 5.2 Consumer Service

**File**: `backend/src/consumer.js`

The Consumer service implements the core stream processing logic, consuming raw price data and applying improvement techniques.

**Key Implementation Details:**

```javascript
// Consumer Group for load balancing
const consumer = kafka.consumer({ groupId: 'crypto-processing-group' });

// Sliding Window Data Structure
const priceHistory = new Map(); // coin -> array of {price, timestamp}

// Clean old data from sliding window
function cleanOldData(coin, currentTime) {
    const history = priceHistory.get(coin);
    const cutoffTime = currentTime - config.consumer.windowSize; // 60 seconds
    return history.filter(entry => entry.timestamp > cutoffTime);
}

// Calculate average price over window
function calculateAverage(history) {
    const sum = history.reduce((acc, entry) => acc + entry.price, 0);
    return sum / history.length;
}

// Detect anomalies (spikes and drops)
function detectAnomaly(currentPrice, previousPrice) {
    const changePercent = ((currentPrice - previousPrice) / previousPrice) * 100;
    
    if (changePercent >= config.consumer.spikeThreshold) {
        return { type: 'spike', change: changePercent };
    } else if (changePercent <= -config.consumer.dropThreshold) {
        return { type: 'drop', change: changePercent };
    }
    return null;
}
```

**Consumer Configuration:**
- **Group ID**: `crypto-processing-group`
- **Window Size**: 60 seconds (sliding window)
- **Spike Threshold**: ≥1% price increase
- **Drop Threshold**: ≥1% price decrease

### 5.3 API Server

**File**: `backend/src/server.js`

The API Server bridges Kafka and the frontend, providing REST endpoints and WebSocket broadcasting.

**REST API Endpoints:**

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/health` | GET | Health check and system info |
| `/api/latest` | GET | Latest data for all coins |
| `/api/latest/:coin` | GET | Latest data for specific coin |
| `/api/history` | GET | Historical messages (query: limit, coin) |
| `/api/stats` | GET | System statistics |

**WebSocket Implementation:**

```javascript
const wss = new WebSocketServer({ server });

// Handle new connections
wss.on('connection', (ws) => {
    // Send current state to new client
    ws.send(JSON.stringify({
        type: 'initial',
        data: Array.from(latestData.values()),
    }));
});

// Broadcast updates to all clients
function broadcast(data) {
    wss.clients.forEach((client) => {
        if (client.readyState === 1) { // OPEN
            client.send(JSON.stringify(data));
        }
    });
}
```

---

## 6. Integration Workflow

### 6.1 Message Flow Diagram

```
┌───────────────────────────────────────────────────────────────────────────┐
│                          INTEGRATION WORKFLOW                              │
└───────────────────────────────────────────────────────────────────────────┘

   ┌─────────────┐                                              ┌────────────┐
   │ CoinGecko   │ ─── HTTP GET /simple/price ────────────────► │  PRODUCER  │
   │ API         │                                              │            │
   └─────────────┘                                              └─────┬──────┘
                                                                      │
                           Raw Price Message                          │
   ┌──────────────────────────────────────────────────────────────────┼──────┐
   │ {                                                                ▼      │
   │   "coin": "bitcoin",                                    ┌──────────────┐│
   │   "price_usd": 43500.00,        ──────────────────────► │ crypto_raw   ││
   │   "change_24h": 2.5,                                    │ (Kafka Topic)││
   │   "timestamp": "2025-12-11T18:12:00Z",                  └──────┬───────┘│
   │   "source": "coingecko"                                        │        │
   │ }                                                              ▼        │
   └──────────────────────────────────────────────────────────────────────────┘
                                                                ┌────────────┐
                                                                │  CONSUMER  │
                                                                │ (Stream    │
                                                                │  Processor)│
                                                                └─────┬──────┘
                                                                      │
                          Processed Message                           │
   ┌──────────────────────────────────────────────────────────────────┼──────┐
   │ {                                                                ▼      │
   │   "coin": "bitcoin",                                    ┌──────────────┐│
   │   "price_usd": 43500.00,        ◄────────────────────── │crypto_process││
   │   "previous_price": 43800.00,                           │ (Kafka Topic)││
   │   "change_pct": -0.68,                                  └──────┬───────┘│
   │   "avg_price_60s": 43650.00,                                   │        │
   │   "window_size": 12,                                           ▼        │
   │   "alert": null,                                        ┌──────────────┐│
   │   "timestamp": "2025-12-11T18:12:00Z",                  │ API SERVER   ││
   │   "processed_at": "2025-12-11T18:12:01Z"                └──────┬───────┘│
   │ }                                                              │        │
   └──────────────────────────────────────────────────────────────────────────┘
                                                                    │
                                                          WebSocket │
                                                                    ▼
                                                             ┌────────────┐
                                                             │  REACT     │
                                                             │  DASHBOARD │
                                                             └────────────┘
```

### 6.2 Sequence Diagram

```
┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐
│CoinGecko │     │ Producer │     │crypto_raw│     │ Consumer │     │ API      │     │Dashboard │
│   API    │     │          │     │  Topic   │     │          │     │ Server   │     │          │
└────┬─────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘
     │                │                │                │                │                │
     │    5 sec interval               │                │                │                │
     │◄───────────────│                │                │                │                │
     │                │                │                │                │                │
     │  GET /simple/price              │                │                │                │
     │◄───────────────│                │                │                │                │
     │                │                │                │                │                │
     │  JSON Response │                │                │                │                │
     │───────────────►│                │                │                │                │
     │                │                │                │                │                │
     │                │   Publish      │                │                │                │
     │                │───────────────►│                │                │                │
     │                │                │                │                │                │
     │                │                │  Consume       │                │                │
     │                │                │───────────────►│                │                │
     │                │                │                │                │                │
     │                │                │                │  Process:      │                │
     │                │                │                │  - Sliding Window               │
     │                │                │                │  - Avg Calc    │                │
     │                │                │                │  - Anomaly Det.│                │
     │                │                │                │                │                │
     │                │                │                │   Publish to   │                │
     │                │                │◄───────────────│ crypto_processed                │
     │                │                │                │                │                │
     │                │                │                │                │  Consume       │
     │                │                │                │                │◄───────────────│
     │                │                │                │                │                │
     │                │                │                │                │  WebSocket     │
     │                │                │                │                │   Broadcast    │
     │                │                │                │                │───────────────►│
     │                │                │                │                │                │
└────┴─────┘     └────┴─────┘     └────┴─────┘     └────┴─────┘     └────┴─────┘     └────┴─────┘
```

### 6.3 Error Handling and Retries

The system implements robust error handling at each integration point:

| Component | Error Scenario | Handling Strategy |
|-----------|----------------|-------------------|
| Producer | API request failure | Log error, continue polling (graceful degradation) |
| Producer | Kafka connection lost | Automatic retry with exponential backoff (8 attempts) |
| Consumer | Message parse error | Log error, skip message, continue processing |
| Consumer | Kafka connection lost | Automatic reconnection via KafkaJS |
| API Server | WebSocket client disconnect | Clean removal from broadcast list |
| Dashboard | WebSocket disconnect | Auto-reconnect after 3 seconds |

---

## 7. Improvement Techniques

### 7.1 Data Transformation

Raw API data is transformed into a structured, consistent format:

**Input (CoinGecko API Response):**
```json
{
  "bitcoin": {
    "usd": 43500.00,
    "usd_24h_change": 2.5
  }
}
```

**Output (Normalized Message):**
```json
{
  "coin": "bitcoin",
  "price_usd": 43500.00,
  "change_24h": 2.5,
  "timestamp": "2025-12-11T18:12:00Z",
  "source": "coingecko"
}
```

### 7.2 Sliding Window Aggregation

The consumer maintains a **60-second sliding window** for each cryptocurrency:

```
Time Window: 60 seconds
─────────────────────────────────────────────────────────────────►
│    t-55s   │    t-45s   │    t-35s   │    t-25s   │    t-15s   │    t-5s    │     t     │
│  $43,200   │  $43,350   │  $43,400   │  $43,500   │  $43,450   │  $43,480   │  $43,520  │
└────────────┴────────────┴────────────┴────────────┴────────────┴────────────┴───────────┘
                                  │
                                  ▼
                   Average (60s): $43,414.29
```

**Implementation:**
```javascript
// Clean entries older than window size
const cutoffTime = currentTime - 60000; // 60 seconds
const filtered = history.filter(entry => entry.timestamp > cutoffTime);

// Calculate average
const avg = history.reduce((sum, e) => sum + e.price, 0) / history.length;
```

### 7.3 Anomaly Detection

The system detects significant price movements in real-time:

```
                    ANOMALY DETECTION
                    
Previous Price: $43,500
Current Price:  $44,000
Change: +1.15%

┌─────────────────────────────────────────────────────────┐
│                                                         │
│  DROP THRESHOLD  ◄──   NORMAL RANGE   ──►  SPIKE       │
│      (-1%)                                 (+1%)        │
│         │                                     │         │
│    ─────┼─────────────────────────────────────┼─────    │
│         ▼                                     ▼         │
│    ⚠️ DROP                                🚀 SPIKE      │
│                                                         │
│              Current Change: +1.15%                     │
│                     │                                   │
│                     ▼                                   │
│            🚀 SPIKE DETECTED!                           │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

**Detection Logic:**
```javascript
function detectAnomaly(currentPrice, previousPrice) {
    const changePercent = ((currentPrice - previousPrice) / previousPrice) * 100;
    
    if (changePercent >= 1.0) {
        return { type: 'spike', change: changePercent };
    } else if (changePercent <= -1.0) {
        return { type: 'drop', change: changePercent };
    }
    return null;
}
```

### 7.4 Data Enrichment

Each processed message is enriched with calculated metrics:

| Field | Description | Calculation |
|-------|-------------|-------------|
| `previous_price` | Last recorded price | Stored from previous message |
| `change_pct` | Percentage change | `((current - previous) / previous) * 100` |
| `avg_price_60s` | 60-second moving average | Sum of window prices / count |
| `window_size` | Number of samples in window | Count of entries in sliding window |
| `alert` | Anomaly type | `'spike'`, `'drop'`, or `null` |
| `alert_change` | Change that triggered alert | Percentage value if alert exists |
| `processed_at` | Processing timestamp | Current server time |

---

## 8. Visual Dashboard

### 8.1 Dashboard Overview

The React-based dashboard provides a comprehensive real-time visualization interface:

```
┌────────────────────────────────────────────────────────────────────────────┐
│                           🚀 CRYPTO STREAM                                  │
│              Real-Time Cryptocurrency Price Analysis with Apache Kafka      │
│                              [● Connected]                                  │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                            │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌──────────────┐      │
│  │ Active Coins │ │Total Messages│ │    Uptime    │ │    Status    │      │
│  │      5       │ │     1,247    │ │   00:15:32   │ │      🟢      │      │
│  └──────────────┘ └──────────────┘ └──────────────┘ └──────────────┘      │
│                                                                            │
├────────────────────────────────────────────────────────────────────────────┤
│  📈 PRICE HISTORY                    [BTC] [ETH] [ADA] [SOL] [DOT]         │
│  ┌────────────────────────────────────────────────────────────────┐       │
│  │     $44,000 ─────────────────────────────────────────────      │       │
│  │            ╱╲                                                  │       │
│  │           ╱  ╲      ╱╲                                         │       │
│  │     $43,500   ╲    ╱  ╲    ╱╲    ╱╲                            │       │
│  │                ╲  ╱    ╲  ╱  ╲  ╱  ╲                           │       │
│  │                 ╲╱      ╲╱    ╲╱    ╲                          │       │
│  │     $43,000 ───────────────────────────────────────────────    │       │
│  │         10:00    10:05    10:10    10:15    10:20               │       │
│  └────────────────────────────────────────────────────────────────┘       │
│                                                                            │
├────────────────────────────────────────────────────────────────────────────┤
│  🔔 ALERT HISTORY                                         [3 alerts]       │
│  ┌────────────────────────────────────────────────────────────────┐       │
│  │ 🚀 BITCOIN    Price Spike: +1.25%              10:15:32        │       │
│  │ ⚠️  ETHEREUM   Price Drop: -1.15%               10:12:15        │       │
│  │ 🚀 SOLANA     Price Spike: +2.30%              10:08:45        │       │
│  └────────────────────────────────────────────────────────────────┘       │
│                                                                            │
├────────────────────────────────────────────────────────────────────────────┤
│                          CRYPTOCURRENCY CARDS                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   │
│  │  ₿ BITCOIN   │  │  Ξ ETHEREUM  │  │  ₳ CARDANO   │  │  ◎ SOLANA    │   │
│  │              │  │              │  │              │  │              │   │
│  │  $43,500.00  │  │  $2,285.00   │  │    $0.52     │  │   $98.50     │   │
│  │   ▲ +0.45%   │  │   ▼ -0.32%   │  │   ▲ +1.20%   │  │   ▲ +0.85%   │   │
│  │              │  │              │  │              │  │              │   │
│  │ 60s Avg:     │  │ 60s Avg:     │  │ 60s Avg:     │  │ 60s Avg:     │   │
│  │ $43,450.00   │  │ $2,290.00    │  │   $0.51      │  │  $97.80      │   │
│  │ Window: 12   │  │ Window: 12   │  │ Window: 12   │  │ Window: 12   │   │
│  └──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘   │
│                                                                            │
│         Powered by Apache Kafka • CoinGecko API • React                    │
│            BSE2083 Assignment - Real-Time Data Streaming                   │
└────────────────────────────────────────────────────────────────────────────┘
```

### 8.2 Dashboard Components

| Component | Description | Real-Time Update |
|-----------|-------------|------------------|
| **Header** | Application title with connection status indicator | Status badge updates on connect/disconnect |
| **Statistics Grid** | Displays active coins, total messages, uptime, connection status | Updates with each message and every second (uptime) |
| **Price History Chart** | Interactive line chart showing price trends | New data points added as prices arrive |
| **Alert History Panel** | Scrollable list of detected anomalies | New alerts prepended to list |
| **Cryptocurrency Cards** | Individual cards for each tracked coin | Price, change %, average, window size update live |

### 8.3 WebSocket Integration

```javascript
// WebSocket Connection with Auto-Reconnect
const connectWebSocket = () => {
    const ws = new WebSocket('ws://localhost:5001');
    
    ws.onopen = () => {
        setIsConnected(true);
        setError(null);
    };
    
    ws.onmessage = (event) => {
        const message = JSON.parse(event.data);
        
        if (message.type === 'initial') {
            // Load initial state for all coins
            setCryptoData(new Map(message.data.map(item => [item.coin, item])));
        } else if (message.type === 'update') {
            // Real-time update for single coin
            setCryptoData(prev => {
                const newMap = new Map(prev);
                newMap.set(message.data.coin, message.data);
                return newMap;
            });
        }
    };
    
    ws.onclose = () => {
        setIsConnected(false);
        // Auto-reconnect after 3 seconds
        setTimeout(() => connectWebSocket(), 3000);
    };
};
```

---

## 9. Testing and Verification

### 9.1 Verification Approach

The system was tested through multiple verification methods:

| Method | Purpose | Outcome |
|--------|---------|---------|
| **Manual Testing** | End-to-end data flow verification | ✅ Data flows correctly through all components |
| **Kafka CLI Tools** | Message inspection and topic verification | ✅ Topics created, messages published/consumed |
| **Browser DevTools** | WebSocket monitoring and network inspection | ✅ Real-time updates received correctly |
| **Log Analysis** | Error detection and performance monitoring | ✅ No critical errors in normal operation |

### 9.2 Test Commands

**Verify Kafka Topics:**
```bash
docker exec -it crypto-kafka kafka-topics --list --bootstrap-server localhost:9092
# Expected output:
# crypto_raw
# crypto_processed
```

**Monitor Raw Messages:**
```bash
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_raw \
  --from-beginning
```

**Monitor Processed Messages:**
```bash
docker exec -it crypto-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_processed \
  --from-beginning
```

### 9.3 Verification Results

| Test Case | Expected Result | Actual Result | Status |
|-----------|-----------------|---------------|--------|
| Kafka cluster starts successfully | Zookeeper and Kafka containers running | Containers healthy after ~30s | ✅ PASS |
| Producer fetches from CoinGecko | Valid price data every 5 seconds | Data fetched and published | ✅ PASS |
| Consumer processes messages | Enriched messages with metrics | Sliding window, avg, anomalies | ✅ PASS |
| API Server broadcasts updates | WebSocket clients receive updates | Real-time updates delivered | ✅ PASS |
| Dashboard displays data | Live price cards and charts | All UI components update | ✅ PASS |
| Anomaly detection triggers | Alerts for >1% price change | Spike/drop alerts displayed | ✅ PASS |
| Auto-reconnection works | Dashboard reconnects after disconnect | Reconnects after 3 seconds | ✅ PASS |

---

## 10. Conclusion

### 10.1 Project Summary

This project successfully demonstrates the implementation of a **real-time data streaming application** using Apache Kafka as the central message broker. The system integrates multiple components through a **publish-subscribe architecture**, enabling seamless real-time communication between services.

### 10.2 Requirements Fulfillment

| Requirement | Implementation | Status |
|-------------|----------------|--------|
| Kafka Setup (Docker) | Docker Compose with Zookeeper and Kafka | ✅ Complete |
| Two Kafka Topics | `crypto_raw` and `crypto_processed` | ✅ Complete |
| Producer System | Node.js with CoinGecko API integration | ✅ Complete |
| Consumer System | Stream processing with KafkaJS | ✅ Complete |
| Improvement Techniques | Sliding window, aggregation, anomaly detection | ✅ Complete |
| Integration Component | Producer → Kafka → Consumer → Dashboard | ✅ Complete |
| Error Handling & Retries | Automatic reconnection, graceful degradation | ✅ Complete |
| **Optional: Visual Dashboard** | React + Recharts with real-time WebSocket | ✅ Complete |

### 10.3 Key Learnings

1. **Message-Driven Architecture**: Kafka's decoupled design enables independent scaling and deployment of services
2. **Stream Processing**: Real-time data transformation and enrichment provides immediate insights
3. **Fault Tolerance**: Kafka's persistence and retry mechanisms ensure reliable message delivery
4. **WebSocket Integration**: Enables sub-second updates to browser-based dashboards
5. **Docker Containerization**: Simplifies infrastructure deployment and reproducibility

### 10.4 Future Improvements

- **Kafka Streams/Quix Streams**: Advanced stream processing with stateful operations
- **Cloud Deployment**: AWS/Azure deployment for production scalability
- **Authentication**: JWT-based API security
- **Multiple Microservices**: Separate services for different analysis functions
- **Historical Data Storage**: Time-series database integration for historical analysis

---

## 11. References

1. Apache Kafka Documentation - https://kafka.apache.org/documentation/
2. KafkaJS Client Library - https://kafka.js.org/docs/getting-started
3. CoinGecko API Documentation - https://www.coingecko.com/en/api/documentation
4. React Documentation - https://react.dev/
5. Docker Compose Documentation - https://docs.docker.com/compose/
6. Confluent Platform Images - https://hub.docker.com/u/confluentinc
7. Recharts Library - https://recharts.org/en-US/

---

## Appendix A: Project Structure

```
PROJECT SII/
├── backend/
│   ├── src/
│   │   ├── producer.js       # Kafka Producer (CoinGecko integration)
│   │   ├── consumer.js       # Kafka Consumer (stream processing)
│   │   ├── server.js         # Express API + WebSocket server
│   │   └── config.js         # Configuration loader
│   └── package.json
├── frontend/
│   ├── src/
│   │   ├── App.jsx           # Main React application
│   │   ├── index.css         # Stylesheet
│   │   └── main.jsx          # Application entry point
│   ├── index.html
│   └── package.json
├── docs/
│   ├── TECHNICAL_DOCUMENTATION.md
│   └── QUICK_START.md
├── docker-compose.yml        # Kafka & Zookeeper setup
├── .env                      # Environment configuration
├── start-all.sh              # Startup script
├── stop-all.sh               # Shutdown script
└── README.md                 # Project overview
```

---

## Appendix B: Environment Configuration

```bash
# Kafka Configuration
KAFKA_BROKER=localhost:9094
KAFKA_TOPIC_RAW=crypto_raw
KAFKA_TOPIC_PROCESSED=crypto_processed

# Producer Configuration
COINGECKO_API_URL=https://api.coingecko.com/api/v3
FETCH_INTERVAL_MS=5000
COINS=bitcoin,ethereum,cardano,solana,polkadot

# Consumer Configuration
WINDOW_SIZE_MS=60000
SPIKE_THRESHOLD_PERCENT=1.0
DROP_THRESHOLD_PERCENT=1.0

# API Server Configuration
API_PORT=5001
CORS_ORIGIN=http://localhost:5173
```

---

## Appendix C: Cloud Deployment with Aiven Kafka

### C.1 Deployment Overview

The system is deployed to the cloud for production accessibility:

| Component | Platform | URL |
|-----------|----------|-----|
| **Kafka Cluster** | Aiven Cloud | `kafka-18cf42ae-siamhossain00300-238a.l.aivencloud.com:27511` |
| **Backend API** | Railway | `https://crypto-stream-api-production.up.railway.app` |
| **Frontend Dashboard** | Vercel | `https://crypto-stream-two.vercel.app` |

### C.2 Aiven Kafka Setup Steps

1. **Create Aiven Account**
   - Sign up at [console.aiven.io](https://console.aiven.io)
   - Create a new project

2. **Create Kafka Service**
   - Select "Apache Kafka" service
   - Choose Free tier (Startup-2)
   - Select region (Asia Pacific)
   - Wait for service to become "Running"

3. **Create Topics**
   - Navigate to Topics in sidebar
   - Create `crypto_raw` topic
   - Create `crypto_processed` topic

4. **Get Connection Credentials**
   - Go to Overview → Connection Information
   - Download certificates:
     - **Access Key** (service.key)
     - **Access Certificate** (service.cert)
     - **CA Certificate** (ca.pem)

### C.3 Aiven mTLS Authentication

Aiven uses **mTLS (Mutual TLS)** with client certificates instead of username/password:

```javascript
// config.js - mTLS Configuration
sslConfig = {
    rejectUnauthorized: true,
    ca: [readFileSync('certs/ca.pem', 'utf-8')],
    key: readFileSync('certs/service.key', 'utf-8'),
    cert: readFileSync('certs/service.cert', 'utf-8'),
};
```

### C.4 Railway Backend Deployment

1. **Create Railway Project**
   - Connect GitHub repository
   - Select backend as root directory

2. **Add Environment Variables**
   ```
   KAFKA_BROKER=kafka-18cf42ae-xxx.aivencloud.com:27511
   KAFKA_TOPIC_RAW=crypto_raw
   KAFKA_TOPIC_PROCESSED=crypto_processed
   KAFKA_SSL_CA=<certificate content>
   KAFKA_SSL_CERT=<certificate content>
   KAFKA_SSL_KEY=<private key content>
   ```

3. **Auto-deployment**
   - Railway auto-deploys on GitHub push
   - All 3 services run in single container (Producer, Consumer, API Server)

### C.5 Vercel Frontend Deployment

1. **Create Vercel Project**
   - Import GitHub repository
   - Set root directory to `frontend`

2. **Configure Build**
   ```json
   // vercel.json
   {
     "buildCommand": "cd frontend && npm install && npm run build",
     "outputDirectory": "frontend/dist",
     "framework": "vite"
   }
   ```

3. **WebSocket Configuration**
   - Frontend auto-connects to Railway WebSocket URL
   - Fallback to localhost for development

### C.6 Cloud Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        CLOUD DEPLOYMENT ARCHITECTURE                     │
└─────────────────────────────────────────────────────────────────────────┘

     COINGECKO API                    AIVEN CLOUD                    USERS
          │                               │                            │
          │ HTTP                          │ Kafka                      │ HTTPS
          ▼                               ▼                            ▼
    ┌───────────────────────────────────────────────────────────────────────┐
    │                         RAILWAY (Backend)                              │
    │  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐               │
    │  │  PRODUCER   │───►│  AIVEN      │───►│  CONSUMER   │               │
    │  │             │    │  KAFKA      │    │             │               │
    │  └─────────────┘    │ (mTLS Auth) │    └──────┬──────┘               │
    │                     │  ┌────────┐ │           │                       │
    │                     │  │crypto_ │ │           ▼                       │
    │                     │  │ raw    │ │    ┌─────────────┐               │
    │                     │  └────────┘ │    │API SERVER   │               │
    │                     │  ┌────────┐ │    │(Express+WS) │               │
    │                     │  │crypto_ │◄├────┤             │               │
    │                     │  │processed│ │    └──────┬──────┘               │
    │                     │  └────────┘ │           │                       │
    │                     └─────────────┘           │ WebSocket             │
    └───────────────────────────────────────────────┼───────────────────────┘
                                                    │
                                                    ▼
                        ┌───────────────────────────────────────────────────┐
                        │                 VERCEL (Frontend)                  │
                        │          React Dashboard (crypto-stream)           │
                        │       https://crypto-stream-two.vercel.app         │
                        └───────────────────────────────────────────────────┘
```

### C.7 Deployment Benefits

| Aspect | Local Docker | Cloud (Aiven + Railway + Vercel) |
|--------|--------------|----------------------------------|
| **Availability** | Only when running | 24/7 accessible |
| **Scalability** | Single machine | Auto-scaling |
| **Maintenance** | Manual | Managed services |
| **Cost** | Free (local) | Free tiers available |
| **Access** | localhost only | Public URLs |
| **SSL/TLS** | Not configured | Automatic HTTPS |

---

**End of Report**
