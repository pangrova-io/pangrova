# Iceberg receipt-backed Dataset owner prerequisite

The V194-qualified managed JDBC Iceberg versioned S3 cohort has immutable original
publication membership. SDK snapshot-tag commits belong to ordinary
non-enrolled tables; they cannot advance the JDBC pointer of an accepted
publication. Dataset owner acquisition and validation for an enrolled source
instead reopen the original accepted SDK metadata and record the exact
membership in the calling catalog's database. Only the dedicated metadata-only
qualification provider may use that authority; ordinary Dataset retention
still declines the enrolled source. No caller's session property selects
qualification, and there is no new public route.

V243 stores one canonical Dataset owner per tenant, referencing the original
publication fingerprint. Acquisition and validation require the current
deployment and the exact historical accepted identity. Retirement resolves the
original accepted publication independently of its current head. The recorded
acquired owner permits idempotent terminal retirement. An uncertain attempt
with no acquired record only receives a permanent tombstone; retirement
remains unproved because earlier ordinary SDK-tag acquisition has no original
host provenance. No transition grants object deletion authority. Ordinary
non-enrolled Iceberg tags and index/materialization admission remain unchanged.

The schema migration order must be V241 → V242 (Paimon Dataset sources) → V243.
Integrate the independent V242 PR before merging this V243 change, and reconcile
the migration manifest without changing any previous migration file or hash.

This change is an internal owner-authority prerequisite, not admission of
public receipt-backed Iceberg Dataset reads, OSS owner qualification, or Native stable split dispatch.
The actual SDK integration fixture includes historical accepted membership,
independent owners, idempotent lifecycle, immutable head and ordinary SDK
retention assertions. It does not establish a physical GC contract or prove
first enrollment is coordinated with earlier ordinary SDK tags. The
qualification remains pending until the exact candidate completes these
integration checks and independent end-to-end validation.
