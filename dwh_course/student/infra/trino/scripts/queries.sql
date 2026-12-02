SHOW CATALOGS;
SHOW TABLES IN lakehouse.korneva;

SELECT count(*) AS pageviews,
       CAST(avg(CAST(views AS decimal(18,6))) AS decimal(18,6)) AS mean_views
FROM lakehouse.korneva.wikipedia_pageviews_2020
WHERE date >= DATE '2020-01-01' AND date < DATE '2020-05-01';


DROP TABLE IF EXISTS memory.default.calendar_flags;

CREATE TABLE memory.default.calendar_flags (
    date        DATE,
    month_name  VARCHAR,
    is_weekend  BOOLEAN
);

INSERT INTO memory.default.calendar_flags
SELECT d, date_format(d, '%Y-%m'), day_of_week(d) IN (6, 7)
FROM UNNEST(sequence(DATE '2020-01-01', DATE '2020-01-07', INTERVAL '1' DAY)) AS t(d)
UNION ALL
SELECT d, date_format(d, '%Y-%m'), day_of_week(d) IN (6, 7)
FROM UNNEST(sequence(DATE '2020-02-01', DATE '2020-02-07', INTERVAL '1' DAY)) AS t(d)
UNION ALL
SELECT d, date_format(d, '%Y-%m'), day_of_week(d) IN (6, 7)
FROM UNNEST(sequence(DATE '2020-03-01', DATE '2020-03-07', INTERVAL '1' DAY)) AS t(d)
UNION ALL
SELECT d, date_format(d, '%Y-%m'), day_of_week(d) IN (6, 7)
FROM UNNEST(sequence(DATE '2020-04-01', DATE '2020-04-07', INTERVAL '1' DAY)) AS t(d);


SELECT COUNT(*) AS n, MIN(date) AS min_d, MAX(date) AS max_d, COUNT(DISTINCT month_name) AS months
FROM memory.default.calendar_flags;


SELECT 
    CASE WHEN c.is_weekend THEN 'Выходные' ELSE 'Будни' END AS day_type,
    COUNT(*) AS covid_articles_in_top,
    CAST(AVG(CAST(p.views AS decimal(18,6))) AS decimal(18,6)) AS mean_views
FROM lakehouse.korneva.wikipedia_pageviews_2020 p
JOIN memory.default.calendar_flags c ON p.date = c.date
WHERE LOWER(p.article) LIKE '%covid%' 
   OR LOWER(p.article) LIKE '%coronavirus%'
   OR LOWER(p.article) LIKE '%pandemic%'
GROUP BY c.is_weekend
ORDER BY c.is_weekend DESC;