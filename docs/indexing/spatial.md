---
title: "Spatial Index (R_TREE)"
description: "R-Tree file pruning for two numeric coordinate columns"
---

# Spatial (R_TREE) Index

`R_TREE(x, y)` indexes the bounding boxes of groups of numeric points. For
a query with finite lower and upper bounds on both indexed axes, Pangrova can
use the original published index file to skip data files whose point boxes are
all disjoint from the query rectangle. The exact SQL filter still evaluates
every surviving row.

```sql
CREATE INDEX store_xy ON prod.analytics.stores (longitude, latitude) USING R_TREE;

SELECT store_id, name
FROM prod.analytics.stores
WHERE longitude BETWEEN -122.4E0 AND -122.3E0
  AND latitude BETWEEN 37.7E0 AND 37.8E0;
```

Both axes are interpreted in the order used by the index. Closed boxes are
conservative: an exclusive query boundary may keep an extra file but can
never remove a matching row. Missing bounds, OR-only constraints, invalid or
unavailable index files, and uncovered snapshots fall back to the normal
scan path.

Use numeric coordinates already normalized to the same coordinate reference
system, axes and units. Pangrova does not infer or transform those properties
from the numeric pair. This pruning path does not qualify a three-axis or a
single-GEOMETRY-column index.

## Exact geometry predicates

The two-operand geometry functions evaluate their geometries rather than a
numeric rectangle; they do not use this point index.

```sql
SELECT store_id, name
FROM prod.analytics.stores
WHERE ST_INTERSECTS(location, ST_GEOMFROMTEXT('POLYGON((-122.4 37.7, -122.3 37.7, -122.3 37.8, -122.4 37.8, -122.4 37.7))'));
```

The geometry example requires POINT values in `location` and uses the exact
supported POINT/POLYGON evaluation; it is not evidence of R_TREE acceleration.

**See Also:** [Index DDL](index-ddl.md), [Spatial Functions](../sql-reference/functions/spatial.md), [GEOMETRY](../data-types/spatial/geometry.md)
