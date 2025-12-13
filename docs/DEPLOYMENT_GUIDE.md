# Deployment Guide: Render + Vercel + Upstash Kafka

## Architecture
```
┌─────────────┐     ┌─────────────────────────┐     ┌─────────────┐
│   VERCEL    │◄────│        RENDER           │────►│  UPSTASH    │
│  (Frontend) │ WSS │   Backend Services      │     │   KAFKA     │
│  React App  │     │ Producer+Consumer+API   │     │  (Managed)  │
└─────────────┘     └─────────────────────────┘     └─────────────┘
```

---

## Step 1: Create Upstash Kafka Cluster

1. Go to **[console.upstash.com](https://console.upstash.com)**
2. Click on **"Kafka"** in the top navigation (not Redis!)
3. Click **"Create Cluster"**
4. Choose settings:
   - **Name**: `crypto-stream`
   - **Region**: Singapore (or closest to you)
   - **Type**: Single Replica (free tier)
5. After creation, go to **Details** tab and copy:
   - **Endpoint** → This is your `KAFKA_BROKER`
   - **Username** → This is your `KAFKA_USERNAME`
   - **Password** → This is your `KAFKA_PASSWORD`

6. Go to **Topics** tab and create two topics:
   - `crypto_raw`
   - `crypto_processed`

---

## Step 2: Deploy Backend to Render

### Option A: Using GitHub (Recommended)

1. Push your code to GitHub
2. Go to **[render.com](https://render.com)** → Sign in
3. Click **"New +"** → **"Web Service"**
4. Connect your GitHub repository
5. Configure:
   - **Name**: `crypto-stream-backend`
   - **Region**: Singapore
   - **Branch**: main
   - **Root Directory**: (leave empty)
   - **Build Command**: `cd backend && npm install`
   - **Start Command**: `cd backend && npm run start:all`
6. Add **Environment Variables**:
   ```
   KAFKA_BROKER=your-upstash-endpoint:9092
   KAFKA_USERNAME=your-upstash-username
   KAFKA_PASSWORD=your-upstash-password
   KAFKA_TOPIC_RAW=crypto_raw
   KAFKA_TOPIC_PROCESSED=crypto_processed
   FETCH_INTERVAL_MS=30000
   COINS=bitcoin,ethereum,cardano,solana,polkadot
   API_PORT=10000
   CORS_ORIGIN=*
   ```
7. Click **"Create Web Service"**

### Option B: Using render.yaml

1. Push code with `render.yaml` to GitHub
2. Go to Render → **"Blueprints"**
3. Connect repository → Render auto-detects `render.yaml`
4. Add environment variables in dashboard

---

## Step 3: Deploy Frontend to Vercel

1. Update `frontend/src/App.jsx` with Render URL:
   ```javascript
   const ws = new WebSocket('wss://YOUR-RENDER-URL.onrender.com');
   ```

2. Deploy to Vercel:
   ```bash
   cd frontend
   npm install -g vercel
   vercel
   ```

3. Or connect GitHub to Vercel:
   - Go to **[vercel.com](https://vercel.com)**
   - Import your repository
   - Set **Root Directory**: `frontend`
   - Add environment variable:
     ```
     VITE_WS_URL=wss://your-render-url.onrender.com
     ```

---

## Environment Variables Summary

### Render (Backend)
| Variable | Example Value |
|----------|---------------|
| `KAFKA_BROKER` | `tops-catfish-1234-us1-kafka.upstash.io:9092` |
| `KAFKA_USERNAME` | `dG9wcy1jYXRmaXNo...` |
| `KAFKA_PASSWORD` | `AhdEHwI1NDnR...` |
| `API_PORT` | `10000` |
| `CORS_ORIGIN` | `https://your-app.vercel.app` |

### Vercel (Frontend)
| Variable | Example Value |
|----------|---------------|
| `VITE_WS_URL` | `wss://crypto-stream-backend.onrender.com` |

---

## Testing Deployment

1. **Check Render logs** to confirm services started
2. **Test API**: `https://your-render-url.onrender.com/api/health`
3. **Open Vercel frontend** to see live dashboard

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| "Connection refused" | Check Upstash credentials, ensure topics exist |
| "No data in dashboard" | Verify CORS_ORIGIN includes your Vercel URL |
| "WebSocket fails" | Use `wss://` (not `ws://`) for production |

---

## Free Tier Limits

| Service | Free Tier |
|---------|-----------|
| **Upstash Kafka** | 10,000 messages/day |
| **Render** | 750 hours/month, spins down after 15min idle |
| **Vercel** | Unlimited static sites |

> **Tip**: Set `FETCH_INTERVAL_MS=60000` (1 minute) to stay within Upstash free limits
