---
title: "Multi-Catalog Example"
description: "End-to-end multi-catalog analytics walkthrough"
---

# Multi-Catalog Example

A complete example registering Iceberg and Paimon catalogs and querying across them.


## End-to-End Example: Multi-Catalog Analytics

Run this isolated local example after the configured standalone quickstart. Use fresh catalog names and unused warehouse directories on the Worker host. Distributed or object-store deployments must separately qualify the selected format/provider route.

**Step 1: Register catalogs**

```sql
-- Iceberg catalog on a fresh local warehouse
CREATE CATALOG demo_iceberg
USING iceberg
WITH (
  'type' = 'hadoop',
  'warehouse' = 'file:///tmp/pangrova-multi-iceberg'
);

-- Paimon catalog for real-time streaming data
CREATE CATALOG demo_paimon
USING paimon
WITH (
  'warehouse' = 'file:///tmp/pangrova-multi-paimon'
);
```

**Step 2: Create schemas and tables**

```sql
CREATE SCHEMA demo_iceberg.analytics;
CREATE SCHEMA demo_paimon.realtime;

CREATE TABLE demo_iceberg.analytics.dim_customers (
  customer_id VARCHAR,
  name VARCHAR,
  email VARCHAR,
  region VARCHAR,
  tier VARCHAR,
  created_at TIMESTAMP
) PARTITIONED BY (region);

CREATE TABLE demo_paimon.realtime.live_orders (
  order_id BIGINT,
  customer_id VARCHAR,
  amount DECIMAL(10, 2),
  order_time TIMESTAMP,
  status VARCHAR
) PARTITIONED BY (status);
```

**Step 3: Insert sample rows and join**

```sql
INSERT INTO demo_iceberg.analytics.dim_customers VALUES
  ('c1', 'Alice', 'alice@example.com', 'east', 'gold', TIMESTAMP '2024-06-01 00:00:00');

INSERT INTO demo_paimon.realtime.live_orders VALUES
  (1, 'c1', 10.00, TIMESTAMP '2024-06-02 00:00:00', 'paid'),
  (2, 'c1', 20.00, TIMESTAMP '2024-06-03 00:00:00', 'paid');
```

The expected aggregate over these sample rows is Alice, gold, 2 orders and
30.00 spend. Verify the returned result and actual connector deployment.

```sql
SELECT
  c.name,
  c.tier,
  COUNT(o.order_id) AS recent_orders,
  SUM(o.amount) AS recent_spend
FROM demo_paimon.realtime.live_orders o
JOIN demo_iceberg.analytics.dim_customers c
  ON o.customer_id = c.customer_id
WHERE o.order_time >= TIMESTAMP '2024-06-01 00:00:00'
GROUP BY c.name, c.tier
ORDER BY recent_spend DESC
LIMIT 20;
```

**Step 4: Inspect and maintain the tables**

Maintenance requires the current controlled-table policy and appropriate authorization.

```sql
-- Compact small files in the Iceberg table
CALL demo_iceberg.compact('analytics.dim_customers');

-- Preview the policy-admitted expiration with a positional dry-run flag.
CALL demo_iceberg.expire_snapshots('analytics.dim_customers', 10, 1704067200000, true);

-- Check catalog status
SHOW CATALOGS;
DESCRIBE CATALOG demo_iceberg;
DESCRIBE CATALOG demo_paimon;
```
