Commands before bundling:
```
   bundle config set build.sqlite3 "--with-sqlite-cflags='-DSQLITE_ENABLE_API_ARMOR=1 -DSQLITE_ENABLE_COLUMN_METADATA=1 -DSQLITE_ENABLE_DBSTAT_VTAB=1 -DSQLITE_ENABLE_FTS3=1 -DSQLITE_ENABLE_FTS3_PARENTHESIS=1 -DSQLITE_ENABLE_FTS4=1 -DSQLITE_ENABLE_FTS5=1 -DSQLITE_ENABLE_GEOPOLY=1 -DSQLITE_ENABLE_RTREE=1 -DSQLITE_ENABLE_JSON1=1 -DSQLITE_ENABLE_MEMORY_MANAGEMENT=1 -DSQLITE_ENABLE_STAT4=1 -DSQLITE_ENABLE_UNLOCK_NOTIFY=1 -DSQLITE_MAX_VARIABLE_NUMBER=250000 -DSQLITE_USE_URI=1 -DSQLITE_ENABLE_MATH_FUNCTIONS=1'"
```


### DuckDB Queries

# Copy ruby parquet to new parquet and add geometry field
``` COPY (
·     SELECT
·         *,
·         ST_GeomFromText(wkt) AS geometry
·     FROM 'ogm.parquet'
· ) TO 'cloud2.parquet' (FORMAT PARQUET, COMPRESSION snappy, PARQUET_VERSION v2);
```

# Query by bbox and order by overlap ratio
```
SELECT *, ST_Area(geometry) / ST_Area(ST_Intersection(geometry, 'POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY)) as ratio
FROM 'ogmwithgeom.parquet'
WHERE provider = 'Stanford' AND
ST_Within('POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY, geometry)
ORDER BY ratio asc;
```

```
SELECT *, ST_Area(geometry) / ST_Area(ST_Intersection(geometry, 'POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY)) as ratio
FROM read_parquet('https://pul-tile-images.s3.us-east-1.amazonaws.com/cloud.parquet')
WHERE provider = 'Stanford' AND
ST_Within('POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY, geometry)
ORDER BY ratio asc;
```

```
SELECT id, title, provider, geometry, ST_Area(geometry) / ST_Area(ST_Intersection(geometry, 'POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY)) as ratio
FROM read_parquet('https://pul-tile-images.s3.us-east-1.amazonaws.com/cloud.parquet')
WHERE provider = 'Stanford' AND
ST_Within('POLYGON ((-90.71 30.67, -90.71 29.20, -89.35 29.20, -89.35 30.67, -90.71 30.67))'::GEOMETRY, geometry)
ORDER BY ratio desc;
```

