# CloudKarafka Setup Guide

## Step 1: Create Account (No Credit Card!)

1. Go to **[cloudkarafka.com](https://www.cloudkarafka.com)**
2. Click **"Sign Up"** → Use GitHub or email
3. Verify your email

---

## Step 2: Create Kafka Instance

1. Click **"Create New Instance"**
2. Select **"Developer Duck"** plan (FREE - $0/month)
3. Choose settings:
   - **Name:** `crypto-stream`
   - **Region:** Pick closest to you
4. Click **"Create"**

---

## Step 3: Get Your Credentials

After creation, click on your instance and go to the **"Details"** tab:

Copy these values:
```
KAFKA_BROKER = servers (all brokers, comma-separated)
KAFKA_USERNAME = Username from SASL/SCRAM page
KAFKA_PASSWORD = Password from SASL/SCRAM page  
KAFKA_TOPIC_PREFIX = Your username followed by "-" (e.g., "abc123-")
```

---

## Step 4: Create Topics

Go to the **"Topics"** tab:

1. Click **"Add Topic"**
2. Create: `crypto_raw` (CloudKarafka will add your prefix automatically)
3. Create: `crypto_processed`

---

## Step 5: Update Your .env File

```bash
# CloudKarafka Configuration
KAFKA_BROKER=velomobile-01.srvs.cloudkafka.com:9094,velomobile-02.srvs.cloudkafka.com:9094
KAFKA_USERNAME=abc123
KAFKA_PASSWORD=yourpassword123
KAFKA_SASL_MECHANISM=scram-sha-512
KAFKA_TOPIC_PREFIX=abc123-
KAFKA_TOPIC_RAW=crypto_raw
KAFKA_TOPIC_PROCESSED=crypto_processed

# Other settings
API_PORT=5001
CORS_ORIGIN=*
FETCH_INTERVAL_MS=30000
```

---

## Step 6: Test Locally

```bash
# With CloudKarafka credentials in .env
cd backend
npm run start:all
```

Check the console - you should see:
```
✅ Connected to Kafka broker
📊 [BITCOIN] $43,500.00 ...
```

---

## Step 7: Deploy to Render

1. Push code to GitHub
2. Go to [render.com](https://render.com) → New Web Service
3. Connect your GitHub repo
4. Set:
   - **Build Command:** `cd backend && npm install`
   - **Start Command:** `cd backend && npm run start:all`
5. Add Environment Variables (from your .env)
6. Deploy!

---

## Troubleshooting

| Error | Solution |
|-------|----------|
| "SASL authentication failed" | Double-check username/password |
| "Topic not found" | Make sure topic prefix matches your CloudKarafka username |
| "Broker not available" | Check if all broker addresses are included |

---

## Free Tier Limits

| Resource | Limit |
|----------|-------|
| Topics | 5 |
| Messages | 10,000/month |
| Retention | 28 days |
| Partitions | 5 total |

> **Tip:** Set `FETCH_INTERVAL_MS=60000` (1 minute) to stay within limits
