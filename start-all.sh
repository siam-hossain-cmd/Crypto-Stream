#!/bin/bash

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${BLUE}🚀 Starting Cryptocurrency Streaming System...${NC}\n"

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}❌ Docker is not running. Please start Docker Desktop first.${NC}"
    exit 1
fi

# Start Kafka infrastructure
echo -e "${YELLOW}📦 Starting Kafka & Zookeeper...${NC}"
docker-compose up -d

# Wait for Kafka to be ready
echo -e "${YELLOW}⏳ Waiting for Kafka to be ready (30 seconds)...${NC}"
sleep 30

# Check if Kafka is running
if ! docker ps | grep -q crypto-kafka; then
    echo -e "${RED}❌ Kafka failed to start. Check Docker logs.${NC}"
    exit 1
fi

echo -e "${GREEN}✅ Kafka is ready!${NC}\n"

# Create a new terminal window for each service (macOS specific)
echo -e "${BLUE}🎯 Starting services in separate terminal windows...${NC}\n"

# Terminal 1: Producer
osascript -e "tell app \"Terminal\"
    do script \"cd '$(pwd)/backend' && echo '🔵 PRODUCER' && npm run producer\"
end tell"

sleep 2

# Terminal 2: Consumer
osascript -e "tell app \"Terminal\"
    do script \"cd '$(pwd)/backend' && echo '🟣 CONSUMER' && npm run consumer\"
end tell"

sleep 2

# Terminal 3: API Server
osascript -e "tell app \"Terminal\"
    do script \"cd '$(pwd)/backend' && echo '🟢 API SERVER' && npm run server\"
end tell"

sleep 2

# Terminal 4: Frontend
osascript -e "tell app \"Terminal\"
    do script \"cd '$(pwd)/frontend' && echo '🟠 FRONTEND' && npm run dev\"
end tell"

echo -e "${GREEN}✅ All services started in separate terminal windows!${NC}\n"
echo -e "${BLUE}📊 Dashboard will be available at: ${YELLOW}http://localhost:5173${NC}"
echo -e "${BLUE}📡 API Server running at: ${YELLOW}http://localhost:5001${NC}\n"
echo -e "${YELLOW}💡 To stop all services:${NC}"
echo -e "   1. Press Ctrl+C in each terminal window"
echo -e "   2. Run: ${GREEN}./stop-all.sh${NC}\n"
