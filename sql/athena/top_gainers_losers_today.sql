-- Top gainers and losers for the latest available trading date sorted by price_change_pct
WITH latest_date AS (
    SELECT MAX(date) AS max_date
    FROM stock_market_db.processed_stocks
),
latest_today AS (
    SELECT
        p.symbol,
        p.timestamp,
        p.close,
        p.previous_close,
        p.price_change,
        p.price_change_pct,
        p.volume,
        p.is_spike,
        p.date,
        ROW_NUMBER() OVER (
            PARTITION BY p.symbol
            ORDER BY p.timestamp DESC
        ) AS rn
    FROM stock_market_db.processed_stocks p
    CROSS JOIN latest_date ld
    WHERE p.date = ld.max_date
)
SELECT
    symbol,
    date,
    timestamp AS latest_timestamp,
    close,
    previous_close,
    ROUND(price_change, 4) AS price_change,
    ROUND(price_change_pct, 2) AS price_change_pct,
    CASE
        WHEN price_change_pct > 0 THEN 'GAINER'
        WHEN price_change_pct < 0 THEN 'LOSER'
        ELSE 'FLAT'
    END AS performance_status,
    volume,
    is_spike
FROM latest_today
WHERE rn = 1
ORDER BY price_change_pct DESC;
