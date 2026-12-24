# V17 R0 S01 — PostgreSQL schema security addendum

Read-only catalog inspection of the same previously validated, fresh synthetic PostgreSQL 16.16 merged-main V433 + shuffle V17 schema. Baseline commit 21d5bdfc80b46f3a6c75f0af0f29e894badd2674, tree 29eccdb5b830aa833d3c6d9e0d6779cfc441891a.

- Exact 318 catalog identities: the 300 managed relations + 18 sequences; no missing/extra identity compared with the frozen schema inventory.
- 0 relation row-level-security enabled, 0 forced RLS, 0 PostgreSQL policies, 0 explicit relation/column/function/default ACL rows; three non-system schemas, with PostgreSQL's actual public schema default ACL recorded. Extension inventory: plpgsql 1.0, pg_catalog; no other extension in this fresh fixture.
- One non-built-in database role and login role, solely the synthetic fixture owner (rendered as <fixture_owner>); no passwords, business records or application user/role rows were read. Empty ACL means the catalog column is null/default, not proof of absent effective privileges.

This confirms fresh deployed-schema structure only. Pangrova's application effective grants, tenant memberships, row/mask policy, authorization revision, command receipts and transaction gates are stored and enforced in original application tables/code, not inferred from native PostgreSQL RLS in the fixture. Real production roles/grants/extensions/SDK-owned external database configuration may differ; S02/S38 must preserve and verify actual deployment authorization. No change to authorization, database state or current production authority was made.

TSVs are canonical tab-delimited CSV with quoted empty fields. The fixture owner's name is replaced only in this public synthetic catalog export; relation identifiers were programmatically compared exactly against the frozen S01 inventory.
