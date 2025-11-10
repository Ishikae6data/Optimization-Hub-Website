# How to Optimize ClickHouse Query Performance: 2025 Playbook

ClickHouse's columnar architecture creates unique performance challenges that generic SQL tuning can't address. This playbook provides battle-tested optimization tactics for three core enterprise workloads: BI dashboards, ad-hoc analytics, and ETL/streaming pipelines.

## Performance Yardsticks

| Metric | Threshold | Context |
|--------|-----------|---------|
| **Query Response Time** | >3s for dashboard queries | BI workloads requiring real-time user interaction |
| **Memory Usage** | >80% of available RAM during queries | Indicates need for better data partitioning or query optimization |
| **Disk I/O Wait** | >20% during analytical queries | Suggests storage bottlenecks or inefficient data layout |
| **Merge Performance** | Background merges taking >1hr | Points to oversized parts or insufficient merge tree tuning |
| **Concurrent Query Throughput** | <100 QPS for simple aggregations | Indicates resource contention or suboptimal indexing |
| **INSERT Latency** | >500ms for batch inserts | Suggests partition key issues or merge tree configuration problems |
| **Part Count per Partition** | >100 active parts | Signals need for more aggressive merge policies |

## Workload Taxonomy

| Workload Type | Characteristics | Performance Goals | Common Bottlenecks |
|---------------|-----------------|-------------------|-------------------|
| **BI Dashboards** | High-frequency analytical queries, sub-second SLA requirements, 10-50 concurrent users, predictable query patterns | <1s p95 latency, >200 QPS throughput | Inefficient primary keys, poor data skipping, excessive part fragmentation |
| **Ad-hoc Analytics** | Exploratory queries with complex joins and aggregations, unpredictable patterns, large data scans | <30s for complex queries, memory-efficient execution | Suboptimal join orders, missing secondary indices, poor partition pruning |
| **ETL/Streaming** | High-volume data processing, continuous ingestion, batch transformations | >10k rows/s ingestion, minimal impact on query performance | Insert bottlenecks, merge storms, resource contention between reads and writes |

## BI Dashboard Optimizations

### 1. Optimize Primary Key Selection for Data Skipping

The most impactful optimization for dashboard performance is selecting primary keys that maximize data skipping during query execution. ClickHouse uses primary key indices to skip entire data blocks, dramatically reducing the amount of data scanned.

**When to apply**: Dashboard queries consistently scan more rows than necessary when they should be targeting specific time ranges or dimension values. You'll see this in query logs where rows_read significantly exceeds rows_to_read_after_primary_key_condition, indicating that ClickHouse is reading entire [granules](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#primary-keys-and-indexes-in-queries) (8192-row data blocks by default) instead of skipping them through primary key filtering.

**How to implement**: Order primary key columns by WHERE clause frequency: time columns first, then high-cardinality dimensions. ClickHouse only uses primary keys for range filtering.

```sql
-- Instead of a generic primary key
CREATE TABLE user_events (
    user_id UInt64,
    event_time DateTime,
    event_type String,
    value Float64
) ENGINE = MergeTree()
ORDER BY (user_id, event_time)
PARTITION BY toYYYYMM(event_time);

-- Optimize for time-range dashboard queries
CREATE TABLE user_events_optimized (
    user_id UInt64,
    event_time DateTime,
    event_type String,
    value Float64
) ENGINE = MergeTree()
ORDER BY (event_time, event_type, user_id)
PARTITION BY toYYYYMM(event_time);
```

**Alternatives**: If you need multiple access patterns, consider using [projection indices](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#projections) to maintain different sort orders for the same data. For extremely high-frequency queries, materialized views with pre-aggregated data often provide better performance than primary key optimization alone.

### 2. Implement Skip Indices for Non-Primary Key Filtering

Skip indices act as bloom filters or other lightweight data structures that help ClickHouse skip entire data blocks when filtering on non-primary key columns. This becomes crucial when dashboard filters include dimensions not covered by your primary key.

**When to apply**: Dashboard queries filter on columns not in the primary key and show high rows_read values in query logs. Particularly effective for string columns with moderate cardinality that appear frequently in WHERE clauses.

**How to implement**: Add [skip indices](https://clickhouse.com/docs/en/optimize/skipping-indexes) based on query patterns: bloom filters for equality, minmax for ranges.

```sql
-- Add skip indices for common dashboard filters
ALTER TABLE user_events_optimized 
ADD INDEX idx_country_bloom country TYPE bloom_filter() GRANULARITY 8192;

ALTER TABLE user_events_optimized 
ADD INDEX idx_value_minmax value TYPE minmax() GRANULARITY 8192;

-- For string pattern matching in dashboard search
ALTER TABLE user_events_optimized 
ADD INDEX idx_event_name_ngram event_name TYPE ngrambf_v1(4, 512, 3, 0) GRANULARITY 8192;
```

For extremely selective filters, consider partitioning by the filter column instead of using skip indices. Sparse primary indices can also be effective for timestamp-heavy workloads where you need both time-based and dimension-based filtering.

### 3. Configure Merge Tree Settings for Read-Heavy Workloads

Dashboard workloads benefit from merge tree configurations that prioritize read performance over write throughput. The key is balancing part sizes to minimize merge overhead while maximizing query performance.

**When to apply**: Dashboards experience inconsistent response times, particularly during peak usage hours when background merges compete with query processing. Monitor `system.merges` table for merge duration and frequency patterns.

**How to implement**: Tune [merge tree settings](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#mergetree-table-engine-configuring) for larger, stable parts: focus on `max_parts_in_total` and `parts_to_throw_insert`.

```sql
-- Optimize for dashboard read performance
CREATE TABLE dashboard_metrics (
    timestamp DateTime,
    metric_name String,
    value Float64,
    dimensions Map(String, String)
) ENGINE = MergeTree()
ORDER BY (timestamp, metric_name)
PARTITION BY toYYYYMM(timestamp)
SETTINGS 
    index_granularity = 8192,
    max_parts_in_total = 50,
    parts_to_throw_insert = 3000,
    merge_max_block_size = 8192000,
    max_bytes_to_merge_at_max_space_in_pool = 161061273600;
```

**Alternatives**: For dashboards with strict SLA requirements, consider using [ReplicatedMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replication) with read replicas to distribute query load. Alternatively, pre-aggregate data using materialized views to avoid complex merge tree optimizations entirely.

### 4. Leverage Materialized Views for Repeated Aggregations

Materialized views pre-compute repeated aggregations, eliminating redundant computation as data arrives.

**When to apply**: Dashboard queries perform the same GROUP BY operations repeatedly, especially when aggregating across large time windows (daily/weekly/monthly rollups). Most effective when aggregation logic is stable and query patterns are predictable.

**How to implement**: Create [materialized views](https://clickhouse.com/docs/en/guides/developer/cascading-materialized-views) matching dashboard aggregation patterns. ClickHouse automatically maintains aggregated data.

```sql
-- Create materialized view for hourly dashboard rollups
CREATE MATERIALIZED VIEW hourly_user_metrics
ENGINE = SummingMergeTree()
ORDER BY (hour, user_segment)
AS SELECT
    toStartOfHour(event_time) as hour,
    user_segment,
    count() as event_count,
    uniq(user_id) as unique_users,
    sum(revenue) as total_revenue
FROM user_events_optimized
GROUP BY hour, user_segment;

-- Dashboard queries become simple lookups
SELECT hour, user_segment, total_revenue
FROM hourly_user_metrics
WHERE hour >= today() - INTERVAL 7 DAY
ORDER BY hour;
```

**Alternatives**: For highly dynamic aggregation requirements, consider using [AggregatingMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/aggregatingmergetree) with custom aggregate functions. Incremental materialized views work well when you need to aggregate only recent data changes.

### 5. Analyze Query Performance with Built-in Profiling Tools

ClickHouse provides built-in tools for query analysis and performance bottleneck identification.

**When to apply**: When queries perform slower than expected and you need to understand the root cause. Essential for identifying whether bottlenecks are in data scanning, memory usage, or processing algorithms.

**How to implement**: Use [EXPLAIN statements](https://clickhouse.com/docs/optimize/query-optimization) and system tables to analyze granule skipping, index usage, and resource consumption.

```sql
-- Analyze query execution plan and index usage
EXPLAIN indexes = 1
SELECT payment_type, COUNT() as trip_count
FROM trips_table
WHERE pickup_datetime >= '2023-01-01' 
  AND pickup_datetime < '2023-04-01'
GROUP BY payment_type;

-- Check query logs for detailed performance metrics
SELECT 
    query_duration_ms,
    read_rows,
    read_bytes,
    memory_usage,
    rows_read - rows_read_after_primary_key as rows_skipped_by_primary_key,
    result_rows
FROM system.query_log
WHERE query LIKE '%trips_table%'
  AND event_time >= now() - INTERVAL 1 HOUR
ORDER BY event_time DESC;
```

**Alternatives**: For production workloads, consider using [query profiling](https://clickhouse.com/docs/optimize/query-optimization) with sampling to avoid overhead. Query condition cache can also help track recurring query patterns automatically.

### 6. Implement PREWHERE for Early Filtering

PREWHERE optimization allows ClickHouse to apply filters before reading all columns, significantly reducing I/O for queries that filter on specific columns while selecting many others.

**When to apply**: Queries that SELECT many columns but filter on just a few, particularly when filter conditions are highly selective. Most effective when filtering columns are stored separately from selected columns in the table structure.

**How to implement**: Use [PREWHERE clause](https://clickhouse.com/docs/en/sql-reference/statements/select/prewhere) for the most selective conditions. ClickHouse can auto-move conditions, but explicit usage provides better control.

```sql
-- Instead of using WHERE for all conditions
SELECT user_id, session_data, event_properties, page_views
FROM user_sessions
WHERE user_segment = 'premium' 
  AND session_date >= '2023-01-01'
  AND session_duration > 300;

-- Optimize with PREWHERE for selective filtering
SELECT user_id, session_data, event_properties, page_views
FROM user_sessions
PREWHERE user_segment = 'premium' 
  AND session_date >= '2023-01-01'
WHERE session_duration > 300;
```

**Alternatives**: ClickHouse automatically applies PREWHERE optimization in many cases, but you can disable automatic optimization and manually control it. For extremely selective filters, consider using skip indices alongside PREWHERE.

## Ad-hoc Analytics Optimizations

### 1. Implement Codec Compression for Large Scan Queries

Column-level compression reduces I/O for large analytical queries by choosing appropriate codecs based on data patterns.

**When to apply**: Large dataset scans with high disk I/O wait times, especially with repetitive data patterns or limited network bandwidth.

**How to implement**: Apply [compression codecs](https://clickhouse.com/docs/en/sql-reference/statements/create/table#column_compression_codec): LZ4/ZSTD for strings, Delta/DoubleDelta for numeric patterns.

```sql
-- Optimize analytics table with appropriate codecs
CREATE TABLE analytics_events (
    timestamp DateTime CODEC(DoubleDelta, LZ4),
    user_id UInt64 CODEC(Delta, LZ4),
    session_id String CODEC(LZ4),
    page_url String CODEC(ZSTD(3)),
    event_properties String CODEC(ZSTD(6)),
    revenue_cents Int64 CODEC(Delta, LZ4)
) ENGINE = MergeTree()
ORDER BY (timestamp, user_id)
PARTITION BY toYYYYMM(timestamp);
```

**Alternatives**: For extremely large datasets, consider using [TTL policies](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-ttl) to automatically compress older data with higher compression ratios. Tiered storage can also move cold data to cheaper storage with different codec settings.

### 2. Optimize Distributed Query Execution with Proper Sharding

Large analytical queries benefit from parallel execution across multiple nodes. The key is designing shard keys that distribute data evenly while allowing for effective query pruning.

**When to apply**: Uneven resource utilization across cluster nodes or queries that don't scale linearly with cluster size.

**How to implement**: Choose [shard keys](https://clickhouse.com/docs/en/engines/table-engines/special/distributed) aligned with common GROUP BY dimensions while maintaining even distribution. Monitor `system.clusters` and query logs.

```sql
-- Create distributed table with optimized sharding
CREATE TABLE analytics_events_distributed AS analytics_events
ENGINE = Distributed('analytics_cluster', 'default', 'analytics_events', rand());

-- For queries that frequently group by user segments
CREATE TABLE analytics_events_dist_by_segment AS analytics_events
ENGINE = Distributed('analytics_cluster', 'default', 'analytics_events', 
    cityHash64(user_segment));

-- Analytics query with proper shard pruning
SELECT 
    user_segment,
    toStartOfWeek(timestamp) as week,
    count() as events,
    uniq(user_id) as unique_users
FROM analytics_events_distributed
WHERE timestamp >= today() - INTERVAL 90 DAY
  AND user_segment IN ('premium', 'enterprise')
GROUP BY user_segment, week
ORDER BY week, user_segment;
```

**Alternatives**: For queries that don't benefit from sharding, consider using [ReplicatedMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replication) without distribution to avoid coordination overhead. Alternatively, use local tables with manual query orchestration for maximum control over execution.

### 3. Leverage Secondary Indices and Projections for Faster Filtering

Complex analytical queries often filter on multiple dimensions that don't fit neatly into a single primary key order. While the primary key can only have one sort order, you can accelerate alternative query patterns using secondary data skipping indices or, more powerfully, projections.

**When to apply**: Unpredictable WHERE clause combinations on high-cardinality dimensions in analytical queries.

**How to implement**: Add secondary [data skipping indices](https://clickhouse.com/docs/en/optimize/skipping-indexes) for targeted filtering, or use projections for more complex patterns.

```sql
-- Add secondary indices for common analytical filtering
ALTER TABLE product_analytics 
ADD INDEX idx_category category_id TYPE set(1000) GRANULARITY 8192;

ALTER TABLE product_analytics 
ADD INDEX idx_country country_code TYPE set(100) GRANULARITY 8192;
```

**Alternatives (The Modern Approach)**: For 2025 workloads, **projections are often the superior and more powerful solution**. Think of a [projection](https://clickhouse.com/docs/en/sql-reference/statements/create/table/#projection) as an automatically managed, pre-aggregated materialized view stored within the table itself. They allow you to define a completely different primary key on the same data, enabling fast filtering and aggregation on various dimensions without duplicating your dataset.

```sql
-- Add a projection to optimize queries grouping by category and country
ALTER TABLE product_analytics ADD PROJECTION p_category_country (
    SELECT
        category_id,
        country_code,
        sum(revenue_usd)
    GROUP BY category_id, country_code
);

-- ClickHouse will automatically use this projection for matching queries
SELECT
    category_id,
    country_code,
    sum(revenue_usd)
FROM product_analytics
WHERE country_code = 'US'
GROUP BY category_id, country_code;
```

### 4. Implement Memory-Efficient Aggregation Strategies

Large analytical aggregations can exceed available memory, causing queries to spill to disk or fail entirely. The solution involves configuring ClickHouse's aggregation algorithms and memory management for your specific workload patterns.

**When to apply**: "Memory limit exceeded" errors or excessive disk spill activity during GROUP BY operations with high-cardinality dimensions.

**How to implement**: Configure [aggregation settings](https://clickhouse.com/docs/en/operations/settings/query-complexity) for external aggregation and use memory-efficient functions like `uniqCombined`.

**Alternatives**: For extremely large aggregations, consider using [materialized views with incremental updates](https://clickhouse.com/docs/en/guides/developer/cascading-materialized-views) to pre-compute partial results. Sampling can also provide approximate results with significantly lower memory requirements.

### 5. Optimize Complex JOIN Performance with Dictionary Tables

Analytical queries often require enriching fact data with multiple dimension tables, leading to complex multi-way JOINs. Dictionary tables provide a more efficient alternative by keeping frequently accessed reference data in memory.

**When to apply**: Multiple JOINs with static reference tables (geography, catalogs, segments) that are accessed heavily but change infrequently.

**How to implement**: Convert dimension tables to [ClickHouse dictionaries](https://clickhouse.com/docs/en/sql-reference/dictionaries/external-dictionaries) and use `dictGet()` functions instead of explicit JOINs.

```sql
-- Create dictionary configuration for product catalog
CREATE DICTIONARY product_dict (
    product_id UInt64,
    category String,
    brand String,
    price_tier String
) PRIMARY KEY product_id
SOURCE(CLICKHOUSE(
    HOST 'localhost'
    PORT 9000
    TABLE 'product_catalog'
    USER 'default'
))
LAYOUT(HASHED())
LIFETIME(MIN 300 MAX 3600);

-- Use dictionary functions in analytical queries
SELECT 
    dictGet('product_dict', 'category', product_id) as category,
    dictGet('product_dict', 'brand', product_id) as brand,
    count() as sales_count,
    sum(revenue_usd) as total_revenue
FROM product_analytics
WHERE timestamp >= today() - INTERVAL 30 DAY
GROUP BY category, brand
HAVING total_revenue > 10000
ORDER BY total_revenue DESC;
```

**Alternatives**: For very large dimension tables, consider using [external dictionaries with HTTP sources](https://clickhouse.com/docs/en/sql-reference/dictionaries/external-dictionaries/external-dicts-dict-sources#http) to maintain fresh reference data. Alternatively, use cached JOINs with optimized join_use_nulls settings for better performance.

## ETL/Streaming Optimizations

### 1. Optimize INSERT Performance with Proper Batching

High-throughput ETL workloads require careful batching strategies to balance ingestion latency with merge tree efficiency. The key insight here is that ClickHouse performs best with moderately-sized batches that align with its internal block structure.

**When to apply**: Inconsistent INSERT performance, excessive small parts causing merge storms, or INSERT latency affecting downstream processing.

**How to implement**: Configure batch sizes based on [optimal INSERT patterns](https://clickhouse.com/docs/en/optimize/bulk-inserts) and monitor part creation rates.

```sql
-- Optimize table settings for high-throughput ingestion
CREATE TABLE streaming_events (
    event_id UInt64,
    timestamp DateTime64(3),
    user_id UInt64,
    event_data String
) ENGINE = MergeTree()
ORDER BY (timestamp, user_id)
PARTITION BY toYYYYMMDD(timestamp)
SETTINGS 
    max_insert_block_size = 1048576,
    min_insert_block_size_rows = 524288,
    min_insert_block_size_bytes = 268435456;

-- Efficient batch INSERT pattern
INSERT INTO streaming_events
SELECT * FROM input('event_id UInt64, timestamp DateTime64(3), user_id UInt64, event_data String')
FORMAT TSV;
```

**Alternatives**: For extremely high-throughput scenarios, consider using [Buffer tables](https://clickhouse.com/docs/en/engines/table-engines/special/buffer) to automatically batch small inserts. Kafka table engine integration can also provide automatic batching for streaming workloads.

### 2. Configure Merge Policies for Write-Heavy Workloads

ETL workloads create many small parts that must be efficiently merged without impacting query performance. The solution involves tuning merge policies to handle high ingestion rates while maintaining read performance.

**When to apply**: Excessive active parts per partition or background merges can't keep pace with INSERT rates.

**How to implement**: Adjust [merge tree policies](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#mergetree-table-engine-configuring) for more aggressive merging without resource starvation during peak periods.

**Alternatives**: For predictable ingestion patterns, consider using [TTL expressions](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-ttl) to automatically manage old data lifecycle. ReplacingMergeTree can also help deduplicate streaming data automatically.

### 3. Implement Efficient Deduplication for Streaming Data

Streaming ETL pipelines often receive duplicate events due to retry logic or at-least-once delivery guarantees. Efficient deduplication is crucial for maintaining data quality without impacting ingestion performance.

**When to apply**: Streaming data sources provide at-least-once delivery semantics or when ETL retry logic may create duplicate records. Most effective when you have natural deduplication keys and can tolerate eventual consistency.

**How to implement**: Use [ReplacingMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replacingmergetree) with window functions to get latest records. Avoid `SELECT ... FINAL` - it forces single-threaded merges and is extremely slow on large tables.

**Alternatives**: For exact-once semantics, consider using [CollapsingMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/collapsingmergetree) with sign columns to handle updates and deletes. External deduplication using Redis or other caching systems can also work for smaller data volumes.

### 4. Use Lightweight Deletes and Updates for Efficient Data Correction

ClickHouse's support for lightweight [DELETE and UPDATE mutations](https://clickhouse.com/docs/en/sql-reference/statements/alter/update) is a game-changer for data correction and compliance, often replacing the need for more complex engines like `CollapsingMergeTree`.

**When to apply**: When you need to remove or modify specific rows for use cases like GDPR right-to-be-forgotten requests, correcting backfills, or removing bad data from a stream without a full table rewrite. These are asynchronous, background operations.

**How to implement**: Use `ALTER TABLE ... DELETE/UPDATE` syntax. ClickHouse plans and executes mutations in the background without blocking reads/writes.

```sql
-- Example for a GDPR delete request
ALTER TABLE deduplicated_events
DELETE WHERE user_id = 12345;

-- Example for correcting a backfilled data point
ALTER TABLE deduplicated_events
UPDATE data = '{"corrected": true}'
WHERE event_id = 'abc-123' AND timestamp = '2025-01-10 12:00:00';

-- You can monitor the progress of mutations
SELECT
    mutation_id,
    command,
    is_done
FROM system.mutations
WHERE table = 'deduplicated_events';
```

**Alternatives**: For frequent, high-volume updates of specific rows, a `ReplacingMergeTree` table design can still be more efficient. For scenarios requiring a log of changes, `CollapsingMergeTree` remains a valid option.


### 5. Implement Efficient Schema Evolution for Streaming Data

Schema evolution requires flexible designs that accommodate changes without interrupting ingestion or breaking queries.

**When to apply**: Streaming data sources frequently add new fields or change data types, requiring schema updates without ETL downtime. Particularly important for JSON-heavy workloads or when supporting multiple data source versions simultaneously.

**How to implement**: Use flexible column types and [schema migration strategies](https://clickhouse.com/docs/en/sql-reference/statements/alter/column) for backward-compatible changes. Map and Tuple types handle semi-structured data well.

```sql
-- Schema-flexible streaming table design
CREATE TABLE flexible_events (
    event_id String,
    timestamp DateTime64(3),
    source_system String,
    event_type String,
    structured_data Tuple(
        user_id Nullable(UInt64),
        session_id Nullable(String),
        value Nullable(Float64)
    ),
    raw_data Map(String, String),  -- For unknown fields
    schema_version UInt8 DEFAULT 1
) ENGINE = MergeTree()
ORDER BY (timestamp, source_system, event_type)
PARTITION BY (toYYYYMMDD(timestamp), source_system);

-- Handle schema evolution gracefully
ALTER TABLE flexible_events 
ADD COLUMN new_field Nullable(String) AFTER structured_data;

-- Query that works across schema versions
SELECT 
    event_type,
    count() as event_count,
    countIf(structured_data.user_id IS NOT NULL) as events_with_user,
    countIf(mapContains(raw_data, 'new_property')) as events_with_new_prop
FROM flexible_events
WHERE timestamp >= today() - INTERVAL 7 DAY
GROUP BY event_type;
```

**Alternatives**: For highly dynamic schemas, consider using [JSON columns](https://clickhouse.com/docs/en/sql-reference/data-types/json) with typed extraction for query performance. External schema registries can also help manage evolution across multiple systems.

### 6. Leverage Query Analyzer for Advanced Optimization

ClickHouse's query analyzer provides enhanced query optimization capabilities, including better join reordering, predicate pushdown, and cost-based optimization decisions that can dramatically improve complex query performance.

**When to apply**: Complex queries with multiple JOINs/subqueries that don't perform well with default optimization, especially multi-table queries where join order matters.

**How to implement**: Enable the [new analyzer](https://clickhouse.com/docs/en/guides/developer/understanding-query-execution-tree-with-explain-syntax) for better query planning and use EXPLAIN PLAN to understand optimization decisions.

```sql
-- Enable modern analyzer for session
SET allow_experimental_analyzer = 1;

-- Analyze complex query optimization with new analyzer
EXPLAIN PLAN
SELECT 
    p.category,
    u.segment,
    count() as orders,
    avg(o.amount) as avg_order_value
FROM orders o
JOIN products p ON o.product_id = p.product_id
JOIN users u ON o.user_id = u.user_id
WHERE o.order_date >= '2023-01-01'
  AND p.category IN ('electronics', 'books')
  AND u.segment = 'premium'
GROUP BY p.category, u.segment;

-- Compare execution with traditional analyzer
SET allow_experimental_analyzer = 0;
EXPLAIN PLAN [same query];
```

**Alternatives**: For queries where the new analyzer doesn't provide benefits, you can selectively disable it. Manual join reordering and query restructuring can also achieve similar optimizations when analyzer improvements aren't sufficient.

### 7. Implement Query Condition Cache for Repeated Patterns

Query condition cache helps ClickHouse optimize frequently repeated query patterns by caching the results of condition evaluations and query planning decisions, reducing overhead for similar queries.

**When to apply**: Many similar queries differing only in parameter values, especially dashboard/reporting workloads with repeated patterns and different time ranges.

**How to implement**: Configure [query cache settings](https://clickhouse.com/docs/en/operations/query-cache) to cache results and condition evaluations for parameterized queries with stable patterns.

```sql
-- Enable query cache for session
SET use_query_cache = 1;
SET query_cache_ttl = 3600;  -- Cache for 1 hour

-- Queries with similar patterns benefit from condition caching
SELECT 
    date_trunc('hour', event_time) as hour,
    count() as event_count,
    uniq(user_id) as unique_users
FROM events
WHERE event_time >= now() - INTERVAL 24 HOUR
  AND event_type = 'page_view'
GROUP BY hour
ORDER BY hour;

-- Subsequent similar queries use cached conditions
SELECT 
    date_trunc('hour', event_time) as hour,
    count() as event_count,
    uniq(user_id) as unique_users
FROM events
WHERE event_time >= now() - INTERVAL 12 HOUR  -- Different time range
  AND event_type = 'page_view'
GROUP BY hour
ORDER BY hour;
```

**Alternatives**: For highly dynamic queries, query caching may not provide benefits and can consume memory. Consider using materialized views for stable aggregation patterns or result set caching at the application level.

## When ClickHouse optimization reaches its limits: The e6data alternative

Even after implementing primary key optimization, skip indices, materialized views, and distributed query tuning, some BI/SQL workloads still face performance bottlenecks. That's where e6data comes in.

**What it is**: e6data is a decentralized, Kubernetes-native lakehouse compute engine delivering 10x faster query performance with 60% lower compute costs through per-vCPU billing and zero data movement. It runs directly on existing data formats (Delta/Iceberg/Hudi, Parquet, CSV, JSON), requiring no migration or rewrites. Teams often keep their existing ClickHouse platform for development workflows while offloading performance-critical queries to e6data for sub-second latency and 1000+ QPS concurrency.

**Key benefits of the e6data approach**:

- **Superior performance architecture**: Decentralized vs. legacy centralized systems eliminates coordinator bottlenecks, delivers sub-second latency, and handles 1000+ concurrent users without SLA degradation through Kubernetes-native stateless services

- **Zero vendor lock-in**: Point directly at current lakehouse data with no movement, migrations, or architectural changes required. Full compatibility with existing governance, catalogs, and BI tools

- **Predictable scaling & costs**: Granular 1-vCPU increment scaling with per-vCPU billing eliminates cluster waste and surprise cost spikes. Instant performance with no cluster spin-up time or manual tuning overhead

**Call-to-action**: [Start a free trial of e6data](https://e6data.com/trial) and see performance comparison on your own workloads. Use our [cost calculator](https://www.e6data.com/pricing) to estimate potential gains.

While ClickHouse excels at real-time analytics with proper optimization, e6data provides an alternative when you need guaranteed sub-second performance without the complexity of merge tree tuning, shard management, or resource allocation optimization. Both platforms can complement each other in enterprise architectures where ClickHouse handles operational analytics while e6data accelerates business-critical dashboard queries.
