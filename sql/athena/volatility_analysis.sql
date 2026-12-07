-- Volatility analysis: rank symbols by maximum and average intraday spread (high - low)
SELECT
    symbol,
    date,
    ROUND(MAX(volatility), 4) AS max_volatility,
    ROUND(AVG(volatility), 4) AS avg_volatility,
    ROUND(STDDEV_SAMP(close), 4) AS close_price_stddev,
    ROUND(MAX(high) - MIN(low), 4) AS daily_price_range,
    ROUND(MAX(ABS(price_change_pct)), 2) AS max_abs_change_pct,
    SUM(CASE WHEN is_spike THEN 1 ELSE 0 END) AS spike_events,
    COUNT(*) AS observations
FROM stock_market_db.processed_stocks
GROUP BY
    symbol,
    date
ORDER BY
    date DESC,
    max_volatility DESC;
