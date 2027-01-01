# V17 S43 read-only retirement evidence preflight (candidate)

This is an offline evidence inventory and signature/hash verifier only. It
does not start or stop services, change credentials, activate a route, remove
a database or file, or authorize retirement. It does not replace the original
V17 G6/G7/G8 gates. The original design SHA is pinned in the script.

Use Python with the exact offline verification dependency
`cryptography==50.0.0` (the reviewed local version); do not install it in the
Meta/Coordinator/Worker runtime. Git is required for original tracked source
inventory. Example:

```bash
python .pangrova/metastore-v17/qualification/retirement/verify-retirement-evidence.py \
  inventory --repo . --commit "$(git rev-parse HEAD)"
```

Inventory is a raw XML direct-edge audit, including explicit Maven profiles,
not a resolved runtime dependency tree. Oracle/test and external Iceberg JDBC
owner review are explicitly distinguished from a legacy runtime edge. Config
findings identify path/line only. The signed final evidence must also include
the actual resolved production artifact graph, actual final retained original
versions and restore evidence. No inferred readiness from source inventory.

Verification requires the exact full source commit, canonical JSON, an
independently pinned Ed25519 operator public-key SHA-256 (raw 32-byte key), its
64-byte signature over exact bytes and distinct local evidence artifacts.
See SCHEMA/EVIDENCE/COUNTS in the verifier for the fixed shape. All required
artifact byte lengths and SHA-256 must agree; outstanding UNKNOWN requires held
custody, actual old writers/drains must be closed, every original native pin
must be verified. Missing/invalid input is NOT_READY. Even the structurally
complete signed result is REVIEW_REQUIRED, not authorization or proof of
semantic/external qualification. No retirement command exists here.

The unit tests use explicitly synthetic isolated temporary Git fixtures and
keys. They prove parser/signature and fail-closed structural behavior, not G8.
