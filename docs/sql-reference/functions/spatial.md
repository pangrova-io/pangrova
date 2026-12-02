---
title: "Spatial Functions"
description: "ST_ geospatial predicates and constructor functions"
---

# Spatial Functions

Geospatial functions for GEOMETRY and GEOGRAPHY types. Data is stored in WKB (Well-Known Binary) format.

---

## ST_GEOMFROMTEXT

```sql
ST_GEOMFROMTEXT(wkt) → VARBINARY
```

Parses a WKT (Well-Known Text) string into a GEOMETRY value (encoded as WKB).

```sql
SELECT ST_GEOMFROMTEXT('POINT (116.39 39.91)') AS point;
```

---

## ST_GEOGRAPHYFROMTEXT

```sql
ST_GEOGRAPHYFROMTEXT(wkt) → VARBINARY
```

Parses a WKT string into a GEOGRAPHY value (encoded as WKB). GEOGRAPHY shares the
GEOMETRY WKB representation; predicates currently evaluate planar coordinates
until a distinct geodesic operator is implemented.

```sql
SELECT ST_GEOGRAPHYFROMTEXT('POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10))') AS region;
```

---

## ST_INTERSECTS

```sql
ST_INTERSECTS(geom1, geom2) → BOOLEAN
```

The Native predicate requires exactly one POINT and one POLYGON in either order. A point on the boundary or in the interior intersects the polygon; other pairings are rejected.

```sql
-- location contains POINT values; search_area contains POLYGON values
SELECT * FROM stores
WHERE ST_INTERSECTS(location, search_area);
```

---

## ST_WITHIN

```sql
ST_WITHIN(geom1, geom2) → BOOLEAN
```

Requires a POINT first and POLYGON second; TRUE only in the polygon interior.

```sql
-- Find all stores within a city boundary
SELECT * FROM stores
WHERE ST_WITHIN(location, city_boundary);
```

---

## ST_CONTAINS

```sql
ST_CONTAINS(geom1, geom2) → BOOLEAN
```

Requires POLYGON first and POINT second; TRUE for a point in the polygon interior.

```sql
-- Find regions that contain a specific point
SELECT region_name FROM regions
WHERE ST_CONTAINS(boundary, query_point);
```

---

## Notes

- GEOMETRY uses planar (Cartesian) coordinate math
- GEOGRAPHY currently uses the same planar coordinate evaluation; geodesic (spherical) math on WGS 84 is not implemented
- These predicates require a POINT/POLYGON pair as specified above; POINT/POINT, POLYGON/POLYGON and other pairs are rejected.
- Both types are stored as WKB binary (reuses VARBINARY column reader)
- Iceberg format-version 3 is required for GEOMETRY/GEOGRAPHY columns
- CRS metadata (default CRS:84) is preserved through Iceberg table properties

**See Also:** [GEOMETRY](../../data-types/spatial/geometry.md), [GEOGRAPHY](../../data-types/spatial/geography.md)
