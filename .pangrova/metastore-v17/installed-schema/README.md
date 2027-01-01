# Metastore V17 R0 — installed schema baseline

This is a **synthetic schema-only baseline**, not a production data snapshot, backend selection, new authority, or approval to delete data.

- Merged main: 21d5bdfc80b46f3a6c75f0af0f29e894badd2674
- Exact Git tree: 29eccdb5b830aa833d3c6d9e0d6779cfc441891a
- V17 FINAL design SHA-256: 2aefac4aa51aa1301a719cee5dbb971211892e39de1fa05f073004a797582828
- Reviewed original registry SHA-256: 941db98364817ce70e2f093af77b88f6f0c8ea1248abcaa05e289679df5d113b
- PostgreSQL 16.16, Linux x86_64, newly initialized isolated database. No application data was read or exported.
- Main SQL: **412** migrations through V433; shuffle SQL: **17** migrations through V17, plus **one Flyway schema-creation history marker**. Both validated; repeat migration applied 0/0. Flyway emitted its existing PostgreSQL 16 support-range warning; this is not a new qualification claim.
- Real pg_catalog observed 302 relations (including exactly two Flyway history tables, public and shuffle). The 300 managed relations (277 tables, 23 views) exactly matched the original registry and V17's 300-row ledger; no extra/missing/kind-mismatched relation. This is the installed Pangrova migration schema, not the external SDK-created catalog schema.

| Evidence | Rows |
|---|---:|
| columns.tsv | 3164 |
| constraints.tsv | 1760 |
| functions.tsv | 471 |
| indexes.tsv | 652 |
| main-migrations.tsv | 412 |
| relations.tsv | 300 |
| sequences.tsv | 18 |
| server.tsv | 1 |
| shuffle-migrations.tsv | 17 |
| triggers.tsv | 1589 |
| view-references.tsv | 119 |
| views.tsv | 23 |


## Interpretation and limitations

Inventory was obtained after applying the exact committed SQL files with the existing Flyway implementation. The original runtime remains the only PostgreSQL/native authority. The two Flyway bookkeeping relations are excluded only from managed inventory, not from migration verification. Function definitions are represented by SHA-256 of the actual escaped PostgreSQL catalog definition; the exact checked-in migration SQL and migration hashes remain the reproduction inputs. Actual view definitions/dependencies, columns, defaults, constraints, indexes, and triggers are listed. PostgreSQL internally generated foreign-key trigger names contain deployment-specific OIDs; those numeric suffixes are normalized to <oid> without altering their semantic trigger definitions. No machine-specific paths, credentials, role rows or business data are included.

S01 is a physical baseline, not completion of S02 field ownership or the R0 technical ADR. External SDK-created Iceberg/Paimon/Lance catalog/namespace metadata needs separate native runtime inventory, including SDK-origin tables and constraints (not copied into Meta). Actual DAO call paths, atomic cross-domain authorization, durable owner/lease/drain and publication contracts, metadata query/visibility parity, migration tooling, and all G6/G7 acceptance remain required. No production cutover, new DDL, old-data deletion, or second authority is implied.

TSV fields use standard tab-delimited CSV quoting. Trailing empty fields are rendered as double-quoted empty strings so the repository whitespace gate does not treat delimiters as trailing whitespace. The parsed values are unchanged.
