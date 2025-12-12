#!/bin/bash

# Colors for output
RED='\033[0;31m'
YELLOW='\033[1;33m'
GREEN='\033[0;32m'
NC='\033[0m' # No Color

echo -e "${YELLOW}🛑 Stopping Cryptocurrency Streaming System...${NC}\n"

# Kill Node.js processes
echo -e "${YELLOW}Stopping Node.js services...${NC}"
pkill -f "node src/producer.js" 2>/dev/null
pkill -f "node src/consumer.js" 2>/dev/null
pkill -f "node src/server.js" 2>/dev/null
pkill -f "vite" 2>/dev/null

# Kill processes on specific ports
lsof -ti:5001 | xargs kill -9 2>/dev/null
lsof -ti:5173 | xargs kill -9 2>/dev/null

# Stop Docker containers
echo -e "${YELLOW}Stopping Docker containers...${NC}"
docker-compose down

echo -e "${GREEN}✅ All services stopped!${NC}\n"
