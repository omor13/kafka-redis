#!/bin/bash

echo "🚀 Setting up TechMart E-commerce Platform..."

# Create project directory structure
mkdir -p backend
mkdir -p frontend
mkdir -p data
mkdir -p logs

echo "📦 Installing Python dependencies..."
pip install -r requirements.txt

echo "🐳 Starting Docker services..."
docker-compose up -d

echo "⏳ Waiting for services to be ready..."
sleep 30

echo "🔍 Checking service health..."

# Check Kafka
echo "Checking Kafka..."
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check Redis
echo "Checking Redis..."
docker exec redis redis-cli ping

echo "✅ Setup complete!"
echo ""
echo "📊 Access the services:"
echo "  • E-commerce App: http://localhost:5000"
echo "  • Kafka UI: http://localhost:8080"
echo "  • Redis Commander: http://localhost:8081"
echo ""
echo "🔧 Useful commands:"
echo "  • View logs: docker-compose logs -f"
echo "  • Stop services: docker-compose down"
echo "  • Restart: docker-compose restart"