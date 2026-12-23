# Native generated-value companion qualification

Run `./run.sh` with a C++20 compiler, OpenSSL development headers and JDK 17+ on Linux. It compiles the actual
generated-value segment codec and selected local reader used by the plan
and Velox overlay. The original v2 wire format (32-byte header, compact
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


The explicit v3 codec keeps the exact v2 vector layout, changes the magic
and schema version, and appends one 33-byte input record per physical row:
a presence byte followed by SHA-256 of the exact UTF-8 logical model input
bytes before a provider-specific prefix. NULL is presence 0 plus 32 zero
bytes; it is distinct from present empty input. A NULL input cannot have a
non-NULL generated value. The original row locator companion binds the
same row ordinal to its physical position. A reader must explicitly admit
v3; a v2 publication is never upgraded to input evidence. Full validation
uses fixed bounded windows; selected proof access checks exact row bounds.
The standalone independent Java golden reads actual C++ bytes and computes
its own hashes. This is a codec qualification, not registration of a new
production capability, not a Stage identity proof, and not an independent
claim that a model ran. The official source-map plan/sink and publication
contract must opt in before this codec can represent a new publication.
