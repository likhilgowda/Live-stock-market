-- Hourly average close price, price range, and total trading volume by symbol
SELECT
    symbol,
    date,
    DATE_TRUNC('hour', timestamp) AS hour_bucket,
    ROUND(AVG(close), 4) AS avg_close_price,
    ROUND(MIN(low), 4) AS hourly_low,
    ROUND(MAX(high), 4) AS hourly_high,
    SUM(volume) AS total_volume,
    COUNT(*) AS tick_count,
    SUM(CASE WHEN is_spike THEN 1 ELSE 0 END) AS spike_count
FROM stock_market_db.processed_stocks
GROUP BY
    symbol,
    date,
    DATE_TRUNC('hour', timestamp)
ORDER BY
    hour_bucket DESC,
    symbol ASC;
