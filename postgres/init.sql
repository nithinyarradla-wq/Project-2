-- PostgreSQL initialization script for Market Data Tracker
-- This script runs automatically when the PostgreSQL container starts

-- Enable TimescaleDB extension if available (optional, for time-series optimization)
-- CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Create table for stock prices
CREATE TABLE IF NOT EXISTS stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    price DECIMAL(18, 6) NOT NULL,
    open_price DECIMAL(18, 6),
    high_price DECIMAL(18, 6),
    low_price DECIMAL(18, 6),
    volume BIGINT,
    data_timestamp TIMESTAMP,
    market_cap DECIMAL(24, 2),
    pe_ratio DECIMAL(10, 4),
    company_name VARCHAR(255),
    currency VARCHAR(10) DEFAULT 'USD',
    kafka_timestamp TIMESTAMP,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create table for cryptocurrency prices
CREATE TABLE IF NOT EXISTS crypto_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(50) NOT NULL,
    price DECIMAL(24, 10) NOT NULL,
    market_cap DECIMAL(24, 2),
    volume_24h DECIMAL(24, 2),
    change_24h DECIMAL(10, 4),
    data_timestamp TIMESTAMP,
    currency VARCHAR(10) DEFAULT 'USD',
    kafka_timestamp TIMESTAMP,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_stock_symbol ON stock_prices(symbol);
CREATE INDEX IF NOT EXISTS idx_stock_timestamp ON stock_prices(data_timestamp);
CREATE INDEX IF NOT EXISTS idx_stock_processed ON stock_prices(processed_at);
CREATE INDEX IF NOT EXISTS idx_stock_symbol_time ON stock_prices(symbol, processed_at DESC);

CREATE INDEX IF NOT EXISTS idx_crypto_symbol ON crypto_prices(symbol);
CREATE INDEX IF NOT EXISTS idx_crypto_timestamp ON crypto_prices(data_timestamp);
CREATE INDEX IF NOT EXISTS idx_crypto_processed ON crypto_prices(processed_at);
CREATE INDEX IF NOT EXISTS idx_crypto_symbol_time ON crypto_prices(symbol, processed_at DESC);

-- Create materialized view for latest stock prices
CREATE MATERIALIZED VIEW IF NOT EXISTS latest_stock_prices AS
SELECT DISTINCT ON (symbol)
    symbol,
    price,
    open_price,
    high_price,
    low_price,
    volume,
    market_cap,
    pe_ratio,
    company_name,
    currency,
    processed_at
FROM stock_prices
ORDER BY symbol, processed_at DESC;

-- Create materialized view for latest crypto prices
CREATE MATERIALIZED VIEW IF NOT EXISTS latest_crypto_prices AS
SELECT DISTINCT ON (symbol)
    symbol,
    price,
    market_cap,
    volume_24h,
    change_24h,
    currency,
    processed_at
FROM crypto_prices
ORDER BY symbol, processed_at DESC;

-- Create view for stock price statistics (hourly aggregates)
CREATE OR REPLACE VIEW stock_hourly_stats AS
SELECT
    symbol,
    date_trunc('hour', processed_at) AS hour,
    AVG(price) AS avg_price,
    MAX(high_price) AS high,
    MIN(low_price) AS low,
    SUM(volume) AS total_volume,
    COUNT(*) AS data_points
FROM stock_prices
GROUP BY symbol, date_trunc('hour', processed_at)
ORDER BY symbol, hour DESC;

-- Create view for crypto price statistics (hourly aggregates)
CREATE OR REPLACE VIEW crypto_hourly_stats AS
SELECT
    symbol,
    date_trunc('hour', processed_at) AS hour,
    AVG(price) AS avg_price,
    MAX(price) AS high,
    MIN(price) AS low,
    AVG(change_24h) AS avg_change_24h,
    COUNT(*) AS data_points
FROM crypto_prices
GROUP BY symbol, date_trunc('hour', processed_at)
ORDER BY symbol, hour DESC;

-- Create view for combined market overview
CREATE OR REPLACE VIEW market_overview AS
SELECT
    'stock' AS market_type,
    symbol,
    price,
    market_cap,
    volume AS volume_metric,
    NULL::DECIMAL AS change_24h,
    processed_at
FROM stock_prices
WHERE processed_at > NOW() - INTERVAL '1 hour'
UNION ALL
SELECT
    'crypto' AS market_type,
    symbol,
    price,
    market_cap,
    volume_24h AS volume_metric,
    change_24h,
    processed_at
FROM crypto_prices
WHERE processed_at > NOW() - INTERVAL '1 hour';

-- Function to refresh materialized views
CREATE OR REPLACE FUNCTION refresh_latest_prices()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW latest_stock_prices;
    REFRESH MATERIALIZED VIEW latest_crypto_prices;
END;
$$ LANGUAGE plpgsql;

-- Create a helper function to get price change percentage
CREATE OR REPLACE FUNCTION get_price_change_pct(
    p_symbol VARCHAR,
    p_market_type VARCHAR,
    p_interval INTERVAL DEFAULT INTERVAL '1 hour'
)
RETURNS DECIMAL AS $$
DECLARE
    v_current_price DECIMAL;
    v_old_price DECIMAL;
    v_change_pct DECIMAL;
BEGIN
    IF p_market_type = 'stock' THEN
        SELECT price INTO v_current_price
        FROM stock_prices
        WHERE symbol = p_symbol
        ORDER BY processed_at DESC
        LIMIT 1;

        SELECT price INTO v_old_price
        FROM stock_prices
        WHERE symbol = p_symbol
          AND processed_at <= NOW() - p_interval
        ORDER BY processed_at DESC
        LIMIT 1;
    ELSE
        SELECT price INTO v_current_price
        FROM crypto_prices
        WHERE symbol = p_symbol
        ORDER BY processed_at DESC
        LIMIT 1;

        SELECT price INTO v_old_price
        FROM crypto_prices
        WHERE symbol = p_symbol
          AND processed_at <= NOW() - p_interval
        ORDER BY processed_at DESC
        LIMIT 1;
    END IF;

    IF v_old_price IS NOT NULL AND v_old_price != 0 THEN
        v_change_pct := ((v_current_price - v_old_price) / v_old_price) * 100;
    ELSE
        v_change_pct := 0;
    END IF;

    RETURN v_change_pct;
END;
$$ LANGUAGE plpgsql;

-- Grant permissions
GRANT SELECT ON ALL TABLES IN SCHEMA public TO marketuser;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO marketuser;

-- Insert sample welcome message (will be visible in logs)
DO $$
BEGIN
    RAISE NOTICE 'Market Data database initialized successfully!';
    RAISE NOTICE 'Tables created: stock_prices, crypto_prices';
    RAISE NOTICE 'Views created: stock_hourly_stats, crypto_hourly_stats, market_overview';
    RAISE NOTICE 'Materialized views: latest_stock_prices, latest_crypto_prices';
END $$;
