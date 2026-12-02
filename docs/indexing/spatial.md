---
title: "Spatial Index (R_TREE)"
description: "R-Tree index for bounding-box and geospatial predicates"
---

# Spatial (R_TREE) Index

The R_TREE JVM strategy stores numeric-coordinate bounding-box evidence. It is not a qualified Native single-GEOMETRY-column index; exact spatial SQL evaluation is a separate path.

## Current boundary

The builder consumes numeric coordinates, not a single GEOMETRY argument. A qualified bound Native R_TREE scan is not available for the documented two-operand spatial SQL predicates.

## Syntax

The type is recognized by Index DDL. No qualified public geometry-index creation and retrieval example is available for this path.

## Query Behavior

```sql
SELECT store_id, name
FROM prod.analytics.stores
WHERE ST_INTERSECTS(location, ST_GEOMFROMTEXT('POLYGON((-122.4 37.7, -122.3 37.7, -122.3 37.8, -122.4 37.8, -122.4 37.7))'));
```

The SQL example requires POINT values in location and evaluates the supported POINT/POLYGON predicate; it is not evidence of R_TREE acceleration.

**See Also:** [Index DDL](index-ddl.md), [Spatial Functions](../sql-reference/functions/spatial.md), [GEOMETRY](../data-types/spatial/geometry.md)
