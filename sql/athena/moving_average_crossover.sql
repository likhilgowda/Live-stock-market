-- Bullish moving average crossover: detect where close crosses above 1-hour moving average
WITH lagged_series AS (
    SELECT
        symbol,
        timestamp,
        date,
        close,
        moving_avg_5min,
        moving_avg_1hour,
        volume,
        LAG(close) OVER (
            PARTITION BY symbol
            ORDER BY timestamp ASC
        ) AS prev_close,
        LAG(moving_avg_1hour) OVER (
            PARTITION BY symbol
            ORDER BY timestamp ASC
        ) AS prev_moving_avg_1hour
    FROM stock_market_db.processed_stocks
)
SELECT
    symbol,
    date,
    timestamp AS crossover_timestamp,
    ROUND(prev_close, 4) AS prev_close,
    ROUND(prev_moving_avg_1hour, 4) AS prev_moving_avg_1hour,
    ROUND(close, 4) AS current_close,
    ROUND(moving_avg_1hour, 4) AS current_moving_avg_1hour,
    ROUND(close - moving_avg_1hour, 4) AS spread_above_ma_1h,
    ROUND(moving_avg_5min, 4) AS moving_avg_5min,
    volume
FROM lagged_series
WHERE prev_close IS NOT NULL
  AND prev_moving_avg_1hour IS NOT NULL
  AND prev_close <= prev_moving_avg_1hour
  AND close > moving_avg_1hour
ORDER BY
    crossover_timestamp DESC,
    symbol ASC;
