"""
Real-Time Stock and Crypto Data Producer

This module fetches real-time stock and cryptocurrency data from free APIs
and publishes them to Kafka topics for downstream processing.
"""

import os
import json
import time
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional

import yfinance as yf
from pycoingecko import CoinGeckoAPI
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MarketDataProducer:
    """Produces market data to Kafka topics."""

    def __init__(self):
        """Initialize the producer with configuration from environment."""
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.stock_topic = os.getenv('KAFKA_TOPIC_STOCKS', 'stock-prices')
        self.crypto_topic = os.getenv('KAFKA_TOPIC_CRYPTO', 'crypto-prices')
        self.fetch_interval = int(os.getenv('FETCH_INTERVAL', '30'))

        # Parse symbols from environment
        stock_symbols_str = os.getenv('STOCK_SYMBOLS', 'AAPL,GOOGL,MSFT,AMZN,TSLA')
        crypto_symbols_str = os.getenv('CRYPTO_SYMBOLS', 'bitcoin,ethereum,dogecoin,cardano,solana')

        self.stock_symbols = [s.strip() for s in stock_symbols_str.split(',')]
        self.crypto_symbols = [s.strip() for s in crypto_symbols_str.split(',')]

        # Initialize APIs
        self.cg = CoinGeckoAPI()

        # Initialize Kafka producer with retry logic
        self.producer = self._create_kafka_producer()

    def _create_kafka_producer(self) -> KafkaProducer:
        """Create Kafka producer with retry logic."""
        max_retries = 10
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=self.kafka_servers.split(','),
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    max_in_flight_requests_per_connection=1
                )
                logger.info(f"Successfully connected to Kafka at {self.kafka_servers}")
                return producer
            except KafkaError as e:
                logger.warning(f"Attempt {attempt + 1}/{max_retries} - Failed to connect to Kafka: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    raise

    def fetch_stock_data(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Fetch real-time stock data using yfinance."""
        try:
            ticker = yf.Ticker(symbol)
            info = ticker.info

            # Get current price data
            hist = ticker.history(period='1d', interval='1m')

            if hist.empty:
                logger.warning(f"No data available for stock {symbol}")
                return None

            latest = hist.iloc[-1]

            data = {
                'symbol': symbol,
                'type': 'stock',
                'price': float(latest['Close']),
                'open': float(latest['Open']),
                'high': float(latest['High']),
                'low': float(latest['Low']),
                'volume': int(latest['Volume']),
                'timestamp': datetime.utcnow().isoformat(),
                'market_cap': info.get('marketCap'),
                'pe_ratio': info.get('trailingPE'),
                'company_name': info.get('shortName', symbol),
                'currency': info.get('currency', 'USD')
            }

            logger.info(f"Fetched stock data for {symbol}: ${data['price']:.2f}")
            return data

        except Exception as e:
            logger.error(f"Error fetching stock data for {symbol}: {e}")
            return None

    def fetch_crypto_data(self, symbols: List[str]) -> List[Dict[str, Any]]:
        """Fetch cryptocurrency data using CoinGecko API."""
        try:
            # CoinGecko allows batch requests
            prices = self.cg.get_price(
                ids=symbols,
                vs_currencies='usd',
                include_market_cap=True,
                include_24hr_vol=True,
                include_24hr_change=True,
                include_last_updated_at=True
            )

            results = []
            for symbol, data in prices.items():
                crypto_data = {
                    'symbol': symbol,
                    'type': 'crypto',
                    'price': data.get('usd', 0),
                    'market_cap': data.get('usd_market_cap'),
                    'volume_24h': data.get('usd_24h_vol'),
                    'change_24h': data.get('usd_24h_change'),
                    'timestamp': datetime.utcnow().isoformat(),
                    'last_updated': data.get('last_updated_at'),
                    'currency': 'USD'
                }
                results.append(crypto_data)
                logger.info(f"Fetched crypto data for {symbol}: ${crypto_data['price']:.2f}")

            return results

        except Exception as e:
            logger.error(f"Error fetching crypto data: {e}")
            return []

    def send_to_kafka(self, topic: str, key: str, data: Dict[str, Any]) -> bool:
        """Send data to a Kafka topic."""
        try:
            future = self.producer.send(topic, key=key, value=data)
            # Wait for confirmation
            record_metadata = future.get(timeout=10)
            logger.debug(
                f"Sent to {topic}: partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}"
            )
            return True
        except KafkaError as e:
            logger.error(f"Failed to send message to Kafka: {e}")
            return False

    def publish_stock_data(self):
        """Fetch and publish stock data for all configured symbols."""
        for symbol in self.stock_symbols:
            data = self.fetch_stock_data(symbol)
            if data:
                self.send_to_kafka(self.stock_topic, symbol, data)

    def publish_crypto_data(self):
        """Fetch and publish crypto data for all configured symbols."""
        crypto_data_list = self.fetch_crypto_data(self.crypto_symbols)
        for data in crypto_data_list:
            self.send_to_kafka(self.crypto_topic, data['symbol'], data)

    def run(self):
        """Main loop to continuously fetch and publish market data."""
        logger.info("Starting Market Data Producer...")
        logger.info(f"Tracking stocks: {self.stock_symbols}")
        logger.info(f"Tracking crypto: {self.crypto_symbols}")
        logger.info(f"Fetch interval: {self.fetch_interval} seconds")

        while True:
            try:
                logger.info("Fetching market data...")

                # Fetch and publish stock data
                self.publish_stock_data()

                # Fetch and publish crypto data
                self.publish_crypto_data()

                # Flush producer to ensure all messages are sent
                self.producer.flush()

                logger.info(f"Sleeping for {self.fetch_interval} seconds...")
                time.sleep(self.fetch_interval)

            except KeyboardInterrupt:
                logger.info("Shutting down producer...")
                break
            except Exception as e:
                logger.error(f"Error in main loop: {e}")
                time.sleep(5)  # Brief pause before retrying

        self.producer.close()
        logger.info("Producer shut down successfully")


def main():
    """Entry point for the producer."""
    producer = MarketDataProducer()
    producer.run()


if __name__ == '__main__':
    main()
