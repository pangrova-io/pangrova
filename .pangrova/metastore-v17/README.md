# Distributed Metastore V17 - R0 source inventory

This directory records the source and resolved dependency baseline before any
metadata authority or deployment changes. The immutable source is merged main
commit `21d5bdfc80b46f3a6c75f0af0f29e894badd2674`, tree
`29eccdb5b830aa833d3c6d9e0d6779cfc441891a`.

This is an initial, verified part of **S01 (R0)**, not completion of S01-S03 or
qualification of a new metadata service. The existing PostgreSQL and native
format owners remain unchanged. No new runtime, wire protocol, database
configuration, migration, or second authority is introduced.

## Reproduce the source baseline

Run from the repository root:

```sh
python3 .pangrova/scripts/generate-v17-r0-baseline.py \
  --commit 21d5bdfc80b46f3a6c75f0af0f29e894badd2674 \
  --check .pangrova/metastore-v17/r0-source-baseline.json
python3 .pangrova/scripts/tests/test_v17_r0_baseline.py
```

The generator reads committed Git objects, not the moving working tree. It
verifies every original main migration SHA-256 from the canonical registry,
separately records Shuffle migration source checksums, and rejects duplicate or
missing declarations.

| Verified source inventory | Result |
|---|---:|
| Tracked Git entries | 12,556 |
| Maven POMs | 147 |
| Metastore POMs, including aggregator | 31 |
| Main registered SQL migrations | 412, highest V433 |
| Independently versioned Shuffle SQL migrations | 17, highest V17 |
| Physical relation declarations (not a live database count) | 300: 277 tables, 23 views |
| Original authority/system-table source candidates | 1,357 |
| Native contract source assets | 811 |
| Protocol source and descriptor assets | 23 |
| Client source candidates | 321 |
| Deployment and CI assets | 91 |

The source candidates are an auditable inventory, not a claim that every
reader, writer, field, role, or cross-domain transaction has already been
classified. Catalog migrations and runtime schema inspection are separate
evidence, as are third-party SDK-created relations.

## Resolved Maven reactor evidence

The actual original reactor dependency tree completed successfully with
Apache Maven 3.9.11, Eclipse Adoptium Java 17.0.21.1, and the existing offline
repository. All **147/147** reactor modules reported success; a focused
136-module run also succeeded. This was dependency resolution, not a full
reactor compile or runtime qualification. The original module manifest and
baseline gate passed.

A successful complete Maven log can be normalized without losing tree depth,
optional annotations, artifact coordinates, or scopes:

```sh
mvn -o -B -DskipTests dependency:tree > r0-maven-tree.log
python3 .pangrova/scripts/generate-v17-r0-baseline.py \
  --commit 21d5bdfc80b46f3a6c75f0af0f29e894badd2674 \
  --maven-tree-log r0-maven-tree.log \
  --check .pangrova/metastore-v17/r0-maven-resolved-dependency-tree.tsv
```

Run the command against the pinned baseline source and the same resolved Maven
repository. The normalized file records all 147 module roots and 10,020
resolved dependency entries. Incomplete, failed or mismatched reactor logs
are rejected.

## Remaining qualification

- S01: installed PostgreSQL catalog and SDK-created relations, all actual
  columns/constraints/triggers/sequences/readers/writers, and public SQL,
  API, UI and original format contracts.
- S02: field-level ownership and the original atomic transaction behavior,
  including effective authorization, fences, receipts, lease/drain, exact
  native roots, historical access and UNKNOWN outcomes. Do not treat source
  name matching as a proven ownership map.
- S03: one independently qualified lock and actual native storage, consensus
  and transport build/test evidence. Existing Lance's Rust lock is not a
  new Meta implementation.
- S04/S05: neutral semantic ports and the single original typed IDL are
  downstream of S02/S03. Neither is activated here.

The production migration and cutover phases retain their separate approval,
qualification, and recovery gates. No dual production authority is allowed.
