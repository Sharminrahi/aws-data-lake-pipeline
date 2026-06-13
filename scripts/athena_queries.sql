-- Verify data loaded
SELECT ticker, COUNT(*) as records, MIN(trade_date), MAX(trade_date)
FROM market_data GROUP BY ticker;

-- Latest enriched metrics
SELECT ticker, trade_date, close, sma_20, sma_50, vwap, bb_upper, bb_lower,
       ROUND(daily_return_pct, 4) as return_pct, bb_signal
FROM market_data
WHERE trade_date = (SELECT MAX(trade_date) FROM market_data)
ORDER BY ticker;

-- Monthly volatility
SELECT ticker,
       SUBSTR(CAST(trade_date AS VARCHAR), 1, 7) as month,
       ROUND(STDDEV(daily_return_pct), 4) as monthly_volatility
FROM market_data
WHERE daily_return_pct IS NOT NULL
GROUP BY ticker, SUBSTR(CAST(trade_date AS VARCHAR), 1, 7)
ORDER BY ticker, month;
