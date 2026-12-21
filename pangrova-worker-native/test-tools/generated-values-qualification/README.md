# Native generated-value companion qualification

Run `./run.sh` with a C++20 compiler on Linux. It compiles the actual
generated-value segment codec and selected local reader used by the plan
and Velox overlay. The original wire format (32-byte header, compact
validity bitmap and canonical little-endian FLOAT32 vectors) is unchanged.
The fixture writes a real 64 MiB-plus mixed-NULL source, completely verifies
its finite and NULL payload in bounded windows, and compares selected sparse
and adjacent rows with independent original values. Two independently reopened
readers use their own streams. A naturally wider vector remains one selected
row; ordinary stopped validation can be retried.

The eager and bounded modes run separately so Linux RSS records their real
local process peaks, excluding the fixture's producer matrix. The bounded
mode includes its two readers, ordinary retry and wide-row fixture.
The data-plane overlay keeps the provider's original checksum-verified
local cache leases, and reads only selected adjacent rows directly into
its admitted Velox output allocation. Physical locator and duplicate
tracking remain in the plan and are not part of this resident-payload
measurement. This is not a full Velox/Worker, cloud or SQL benchmark.
