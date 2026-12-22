---
title: "Literal-Only Types"
description: "TIME, TIMESTAMP WITH TIME ZONE, and INTERVAL literal types"
---

# Literal-Only Types

Types whose literal form matters most when reading the reference. TIMESTAMP WITH TIME ZONE and INTERVAL
have dedicated literal forms; TIME is also a column type carried by connector schemas.


## TIME

| Property | Value |
|----------|-------|
| Storage | Time of day without timezone |
| Format | `HH:MM:SS[.ffffff]` |
| Literal syntax | `TIME '12:34:56.123456'` |
| Fractional precision | At most 6 digits, taken from the written text |

```sql
SELECT TIME '12:34:56.123456' AS event_time;

ALTER TABLE events ADD COLUMN at_time TIME DEFAULT TIME '12:34:56.123456';
```

The fraction as written is the declared precision, so `TIME '12:34:56.120'` keeps three digits rather
than being widened. `TIME` also stays usable as a table or column name and as a `CAST` target, so the
literal is only recognized in front of a quoted string. The JDBC driver renders a bound `LocalTime` or
`java.sql.Time` as this literal; a value finer than a microsecond fails with SQLState `22003` instead of
being rounded. TIME WITH TIME ZONE has no literal form and cannot be bound as a parameter.

---

## TIMESTAMP WITH TIME ZONE

| Property | Value |
|----------|-------|
| Storage | Timestamp with microsecond precision and timezone |
| Internal type | `TIMESTAMP_TZ` |
| Format | `YYYY-MM-DD HH:MM:SS[.ffffff]{+HH:MM|-HH:MM|Z}` |
| Offset | Required; the literal states its own instant |
| Fractional precision | At most 6 digits |

```sql
SELECT TIMESTAMP WITH TIME ZONE '2024-01-15 10:30:00+08:00' AS ts_tz;
```

The declared offset is folded into the instant, so the same literal plans to the same value in every
session and the session time zone never shifts it. `2024-01-15 10:30:00+08:00` and
`2024-01-15 02:30:00Z` are the same instant. Text without an offset, with an offset spelled `+0800`,
or with more than six fractional digits is rejected while the statement is parsed. The ISO-8601 `T`
separator between date and time is accepted; the canonical SQL spelling uses a space.

The JDBC driver renders a bound `OffsetDateTime`, `ZonedDateTime` or `Instant` as this literal in UTC,
which is how a zoned instant is written through client-side parameterization.

---

## INTERVAL

| Property | Value |
|----------|-------|
| Variants | `INTERVAL YEAR TO MONTH`, `INTERVAL DAY TO SECOND` |
| Use case | Date/time arithmetic |

```sql
-- Year-to-month interval
SELECT INTERVAL '1-6' YEAR TO MONTH;

-- Day-to-second interval
SELECT INTERVAL '3 12:30:00' DAY TO SECOND;

-- Date arithmetic
SELECT event_time + INTERVAL '7' DAY AS next_week FROM events;
SELECT order_date - INTERVAL '1' MONTH AS last_month FROM orders;
```
