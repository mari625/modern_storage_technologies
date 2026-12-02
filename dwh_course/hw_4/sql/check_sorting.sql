SELECT name, engine, sorting_key, partition_key
FROM system.tables
WHERE database = 'raw' AND name IN ('sales_a', 'sales_b')
ORDER BY name
FORMAT PrettyCompact;