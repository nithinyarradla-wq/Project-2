# Real-Time Stock & Crypto Tracker

A real-time market data pipeline that ingests stock and cryptocurrency prices, processes them using Apache Spark Streaming, stores them in PostgreSQL, and visualizes them through Grafana dashboards.

## Architecture

```
┌─────────────────┐     ┌─────────────┐     ┌─────────────────┐     ┌────────────┐     ┌─────────┐
│  Market APIs    │────▶│   Kafka     │────▶│  Spark Stream   │────▶│ PostgreSQL │────▶│ Grafana │
│ (Yahoo/CoinGecko)│    │  Producer   │     │   Processor     │     │            │     │         │
└─────────────────┘     └─────────────┘     └─────────────────┘     └────────────┘     └─────────┘
```

### Components

| Component | Technology | Purpose |
|-----------|------------|---------|
| Data Ingestion | Kafka Producer + yfinance/CoinGecko | Fetch and publish real-time market data |
| Message Broker | Apache Kafka | Buffer and distribute market data streams |
| Stream Processing | Apache Spark Streaming | Process and transform data in real-time |
| Storage | PostgreSQL | Persist processed market data |
| Visualization | Grafana | Real-time dashboards and monitoring |

## Quick Start

### Prerequisites

- Docker and Docker Compose
- 4GB+ available RAM

### Launch the Stack

```bash
# Clone and navigate to project
cd Real-Time-Stock-Crypto-Tracker

# Copy environment configuration
cp .env.example .env

# Start all services
docker-compose up -d

# Check service status
docker-compose ps
```

### Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| Grafana Dashboard | http://localhost:3000 | admin / admin123 |
| Kafka UI | http://localhost:8080 | - |
| Spark Master UI | http://localhost:8081 | - |
| PostgreSQL | localhost:5432 | marketuser / marketpass123 |

## Configuration

### Environment Variables

Edit `.env` to customize:

```bash
# Symbols to track (comma-separated)
STOCK_SYMBOLS=AAPL,GOOGL,MSFT,AMZN,TSLA
CRYPTO_SYMBOLS=bitcoin,ethereum,dogecoin,cardano,solana

# Fetch interval in seconds
FETCH_INTERVAL=30

# Database credentials
POSTGRES_USER=marketuser
POSTGRES_PASSWORD=marketpass123
```

### Adding New Symbols

1. Edit the `STOCK_SYMBOLS` or `CRYPTO_SYMBOLS` in `.env`
2. Restart the producer: `docker-compose restart kafka-producer`

## Services

### Kafka Producer

Fetches market data from:
- **Stocks**: Yahoo Finance API (via yfinance)
- **Crypto**: CoinGecko API (free, no key required)

Publishes to Kafka topics:
- `stock-prices`: Stock market data
- `crypto-prices`: Cryptocurrency data

### Spark Processor

- Consumes from Kafka topics
- Parses and transforms JSON messages
- Writes to PostgreSQL tables using JDBC
- Supports exactly-once semantics with checkpointing

### PostgreSQL Schema

```sql
-- Main tables
stock_prices    -- Historical stock price data
crypto_prices   -- Historical crypto price data

-- Views
stock_hourly_stats   -- Hourly aggregations for stocks
crypto_hourly_stats  -- Hourly aggregations for crypto
market_overview      -- Combined market view

-- Materialized views (for latest prices)
latest_stock_prices
latest_crypto_prices
```

### Grafana Dashboards

Pre-configured dashboard includes:
- Real-time price charts (stocks & crypto)
- Individual asset stat panels
- 24-hour change indicators
- Summary tables with key metrics
- Market cap distribution charts
- Data ingestion metrics

## Development

### Project Structure

```
├── docker-compose.yml          # Main orchestration file
├── kafka_producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             # Market data producer
├── spark_processor/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── processor.py            # Spark streaming processor
├── postgres/
│   └── init.sql                # Database schema
├── grafana/
│   ├── dashboards/
│   │   └── market-overview.json
│   └── provisioning/
│       ├── dashboards/
│       └── datasources/
├── requirements.txt            # Python dependencies
└── .env.example                # Configuration template
```

### Running Locally (Development)

```bash
# Start infrastructure only
docker-compose up -d zookeeper kafka postgres grafana spark-master spark-worker

# Run producer locally
cd kafka_producer
pip install -r requirements.txt
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092
python producer.py
```

### Viewing Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f kafka-producer
docker-compose logs -f spark-processor
```

### Querying Data

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U marketuser -d market_data

# Sample queries
SELECT * FROM stock_prices ORDER BY processed_at DESC LIMIT 10;
SELECT * FROM crypto_prices ORDER BY processed_at DESC LIMIT 10;
SELECT * FROM market_overview LIMIT 20;
```

## Monitoring

### Kafka Topics

Access Kafka UI at http://localhost:8080 to:
- View topic messages
- Monitor consumer lag
- Check broker health

### Spark Jobs

Access Spark Master UI at http://localhost:8081 to:
- View running applications
- Monitor executor status
- Check job progress

## Troubleshooting

### Common Issues

**Kafka not starting:**
```bash
docker-compose restart zookeeper kafka
```

**No data in Grafana:**
1. Check producer logs: `docker-compose logs kafka-producer`
2. Verify Kafka topics have data via Kafka UI
3. Check processor logs: `docker-compose logs spark-processor`

**Database connection errors:**
```bash
docker-compose restart postgres
# Wait for it to be healthy
docker-compose ps
```

### Health Checks

```bash
# Check all services
docker-compose ps

# Verify Kafka is receiving data
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-prices \
  --from-beginning \
  --max-messages 5
```

## Cleanup

```bash
# Stop all services
docker-compose down

# Stop and remove volumes (deletes all data)
docker-compose down -v

# Remove built images
docker-compose down --rmi local
```

## License

MIT License
