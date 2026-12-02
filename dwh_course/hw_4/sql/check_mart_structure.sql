SELECT name, engine, sorting_key, partition_key
FROM system.tables
WHERE database = 'marts'
ORDER BY name
FORMAT PrettyCompact;