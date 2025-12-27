"""
Spark Streaming Processor for Market Data

This module consumes market data from Kafka topics, processes it in real-time,
and writes the processed data to PostgreSQL for persistence and analysis.
"""

import os
import logging
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, max as spark_max,
    min as spark_min, count, expr, lit, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, TimestampType
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MarketDataProcessor:
    """Processes market data streams from Kafka and writes to PostgreSQL."""

    def __init__(self):
        """Initialize the processor with configuration from environment."""
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.stock_topic = os.getenv('KAFKA_TOPIC_STOCKS', 'stock-prices')
        self.crypto_topic = os.getenv('KAFKA_TOPIC_CRYPTO', 'crypto-prices')

        # PostgreSQL configuration
        self.pg_host = os.getenv('POSTGRES_HOST', 'postgres')
        self.pg_port = os.getenv('POSTGRES_PORT', '5432')
        self.pg_db = os.getenv('POSTGRES_DB', 'market_data')
        self.pg_user = os.getenv('POSTGRES_USER', 'marketuser')
        self.pg_password = os.getenv('POSTGRES_PASSWORD', 'marketpass123')

        self.jdbc_url = f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_db}"
        self.jdbc_properties = {
            "user": self.pg_user,
            "password": self.pg_password,
            "driver": "org.postgresql.Driver"
        }

        # Initialize Spark session
        self.spark = self._create_spark_session()

        # Define schemas
        self.stock_schema = self._get_stock_schema()
        self.crypto_schema = self._get_crypto_schema()

    def _create_spark_session(self) -> SparkSession:
        """Create and configure Spark session."""
        spark = SparkSession.builder \
            .appName("MarketDataProcessor") \
            .config("spark.streaming.stopGracefullyOnShutdown", "true") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                    "org.postgresql:postgresql:42.6.0") \
            .getOrCreate()

        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created successfully")
        return spark

    def _get_stock_schema(self) -> StructType:
        """Define schema for stock data."""
        return StructType([
            StructField("symbol", StringType(), True),
            StructField("type", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("open", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("volume", LongType(), True),
            StructField("timestamp", StringType(), True),
            StructField("market_cap", DoubleType(), True),
            StructField("pe_ratio", DoubleType(), True),
            StructField("company_name", StringType(), True),
            StructField("currency", StringType(), True)
        ])

    def _get_crypto_schema(self) -> StructType:
        """Define schema for crypto data."""
        return StructType([
            StructField("symbol", StringType(), True),
            StructField("type", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("market_cap", DoubleType(), True),
            StructField("volume_24h", DoubleType(), True),
            StructField("change_24h", DoubleType(), True),
            StructField("timestamp", StringType(), True),
            StructField("last_updated", LongType(), True),
            StructField("currency", StringType(), True)
        ])

    def read_kafka_stream(self, topic: str):
        """Read streaming data from a Kafka topic."""
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

    def process_stock_stream(self):
        """Process stock data stream."""
        logger.info(f"Starting stock stream from topic: {self.stock_topic}")

        # Read from Kafka
        raw_stream = self.read_kafka_stream(self.stock_topic)

        # Parse JSON and extract fields
        parsed_stream = raw_stream \
            .select(
                col("key").cast("string").alias("key"),
                from_json(col("value").cast("string"), self.stock_schema).alias("data"),
                col("timestamp").alias("kafka_timestamp")
            ) \
            .select(
                col("data.symbol").alias("symbol"),
                col("data.price").alias("price"),
                col("data.open").alias("open_price"),
                col("data.high").alias("high_price"),
                col("data.low").alias("low_price"),
                col("data.volume").alias("volume"),
                col("data.timestamp").alias("data_timestamp"),
                col("data.market_cap").alias("market_cap"),
                col("data.pe_ratio").alias("pe_ratio"),
                col("data.company_name").alias("company_name"),
                col("data.currency").alias("currency"),
                col("kafka_timestamp"),
                current_timestamp().alias("processed_at")
            )

        return parsed_stream

    def process_crypto_stream(self):
        """Process cryptocurrency data stream."""
        logger.info(f"Starting crypto stream from topic: {self.crypto_topic}")

        # Read from Kafka
        raw_stream = self.read_kafka_stream(self.crypto_topic)

        # Parse JSON and extract fields
        parsed_stream = raw_stream \
            .select(
                col("key").cast("string").alias("key"),
                from_json(col("value").cast("string"), self.crypto_schema).alias("data"),
                col("timestamp").alias("kafka_timestamp")
            ) \
            .select(
                col("data.symbol").alias("symbol"),
                col("data.price").alias("price"),
                col("data.market_cap").alias("market_cap"),
                col("data.volume_24h").alias("volume_24h"),
                col("data.change_24h").alias("change_24h"),
                col("data.timestamp").alias("data_timestamp"),
                col("data.currency").alias("currency"),
                col("kafka_timestamp"),
                current_timestamp().alias("processed_at")
            )

        return parsed_stream

    def write_to_postgres(self, df, table_name: str):
        """Write streaming DataFrame to PostgreSQL using foreachBatch."""
        def write_batch(batch_df, batch_id):
            if batch_df.count() > 0:
                try:
                    batch_df.write \
                        .format("jdbc") \
                        .option("url", self.jdbc_url) \
                        .option("dbtable", table_name) \
                        .option("user", self.pg_user) \
                        .option("password", self.pg_password) \
                        .option("driver", "org.postgresql.Driver") \
                        .mode("append") \
                        .save()
                    logger.info(f"Wrote batch {batch_id} to {table_name}: {batch_df.count()} rows")
                except Exception as e:
                    logger.error(f"Error writing batch {batch_id} to {table_name}: {e}")

        return df.writeStream \
            .foreachBatch(write_batch) \
            .outputMode("append") \
            .option("checkpointLocation", f"/tmp/checkpoint/{table_name}") \
            .start()

    def run(self):
        """Main method to run the streaming processor."""
        logger.info("Starting Market Data Processor...")
        logger.info(f"Kafka servers: {self.kafka_servers}")
        logger.info(f"Stock topic: {self.stock_topic}")
        logger.info(f"Crypto topic: {self.crypto_topic}")
        logger.info(f"PostgreSQL: {self.jdbc_url}")

        try:
            # Process stock stream
            stock_stream = self.process_stock_stream()
            stock_query = self.write_to_postgres(stock_stream, "stock_prices")

            # Process crypto stream
            crypto_stream = self.process_crypto_stream()
            crypto_query = self.write_to_postgres(crypto_stream, "crypto_prices")

            # Also write to console for debugging
            console_query = stock_stream.writeStream \
                .outputMode("append") \
                .format("console") \
                .option("truncate", "false") \
                .start()

            logger.info("All streaming queries started successfully")

            # Wait for termination
            self.spark.streams.awaitAnyTermination()

        except KeyboardInterrupt:
            logger.info("Shutting down processor...")
        except Exception as e:
            logger.error(f"Error in processor: {e}")
            raise
        finally:
            self.spark.stop()
            logger.info("Processor shut down successfully")


def main():
    """Entry point for the processor."""
    processor = MarketDataProcessor()
    processor.run()


if __name__ == '__main__':
    main()
