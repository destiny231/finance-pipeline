-- 1. Deduplicate on (ticker, date) with ROW_NUMBER

WITH with_dup AS (
  SELECT * FROM workspace.finance.prices_proto
  UNION ALL
  SELECT * FROM workspace.finance.prices_proto
  WHERE ticker = 'AAPL' AND date = '2024-12-31'
),
ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY source_file DESC) AS rn
  FROM with_dup
)
SELECT COUNT(*) AS rows_after_dedupe
FROM ranked
WHERE rn = 1;

-- 2. Calculate daily returns using LAG

SELECT ticker,
       date,
       adj_close,
       LAG(adj_close) OVER (PARTITION BY ticker ORDER BY date) AS prev_adj_close,
    adj_close / LAG(adj_close) OVER (PARTITION BY ticker ORDER BY date) - 1 AS daily_return
FROM workspace.finance.prices_proto
WHERE ticker = 'AAPL'
ORDER BY date
LIMIT 3;

-- 3. Running total of volume per ticker using SUM() window function

SELECT ticker,
       date,
       volume,
       SUM(volume) OVER (
         PARTITION BY ticker
         ORDER BY date
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_volume
FROM workspace.finance.prices_proto
WHERE ticker = 'AAPL'
ORDER BY date
LIMIT 3;

-- 3b. Check: the last running total should equal the ticker's total volume

SELECT SUM(volume) AS total_volume
FROM workspace.finance.prices_proto
WHERE ticker = 'AAPL';

-- 4. Identify missing trading days for each ticker: anti-join of ticker × weekday against prices

WITH weekdays AS (
  SELECT d AS date
  FROM (SELECT explode(sequence(DATE'2019-01-01', DATE'2024-12-31', INTERVAL 1 DAY)) AS d)
  WHERE dayofweek(d) NOT IN (1, 7)
),
expected AS (
  SELECT t.ticker, w.date
  FROM (SELECT DISTINCT ticker FROM workspace.finance.prices_proto) AS t
  CROSS JOIN weekdays AS w
),
missing AS (
  SELECT e.ticker, e.date
  FROM expected AS e
  LEFT ANTI JOIN workspace.finance.prices_proto AS p
    ON e.ticker = p.ticker AND e.date = p.date
)
SELECT date, COUNT(*) AS tickers_missing
FROM missing
GROUP BY date
ORDER BY date;