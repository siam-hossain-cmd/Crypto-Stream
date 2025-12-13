# Multi-stage Dockerfile for Crypto Stream Backend
# Includes Kafka, Zookeeper, and Node.js services

FROM node:18-alpine

# Install dependencies for running background processes
RUN apk add --no-cache bash

# Create app directory
WORKDIR /app

# Copy backend package files
COPY backend/package*.json ./backend/

# Install backend dependencies
WORKDIR /app/backend
RUN npm install --production

# Copy backend source
COPY backend/src ./src

# Copy environment file
WORKDIR /app
COPY .env.example ./.env

# Expose API port
EXPOSE 10000

# Set environment variables
ENV NODE_ENV=production
ENV API_PORT=10000

# Start all services
WORKDIR /app/backend
CMD ["node", "src/start-all.js"]
