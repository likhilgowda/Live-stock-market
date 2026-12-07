-- Latest close price, change, and rolling metrics for each tracked stock symbol
WITH ranked_quotes AS (
    SELECT
        symbol,
        timestamp,
        open,
        high,
        low,
        close,
        volume,
        previous_close,
        price_change,
        price_change_pct,
        moving_avg_5min,
        moving_avg_1hour,
        volatility,
        is_spike,
        date,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY timestamp DESC
        ) AS rn
    FROM stock_market_db.processed_stocks
)
SELECT
    symbol,
    timestamp AS latest_timestamp,
    open,
    high,
    low,
    close AS latest_close,
    previous_close,
    price_change,
    ROUND(price_change_pct, 2) AS price_change_pct,
    volume,
    moving_avg_5min,
    moving_avg_1hour,
    volatility,
    is_spike,
    date
FROM ranked_quotes
WHERE rn = 1
ORDER BY symbol;
