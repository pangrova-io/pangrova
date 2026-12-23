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
claim that a model ran. The v3 source-map contract materializes the logical text argument once,
passes that same field to AI_EMBED and the original artifact sink, and
records its exact SHA-256 with the vector under the same row ordinal. The
sink validates UTF-8 and uses the original memory, spill, write, immutable
output and terminal-report owners. The current Native overlay contract
selects v3 or the exact historical v2 format from the admitted artifact
identity; old v2 rows retain values and locators but no input evidence.

The source-code registration does not constitute a qualified Native build.
A contract revision changes the real Native capability advertisement and
requires the existing formal CI capture before replacing either binary
fixture. Do not edit, synthesize or waive an actual Native inventory.
The original jobs already capture current-source bytes before comparison:

* `.github/workflows/native-platform.yml`, step
  `native-catalogue-capture`, runs
  `.pangrova/scripts/record-native-capability-capture.py --kind function-catalogue`
  against the actual current-source linked exporter and Native library.
  Retain the `native-function-catalogue-<platform>-attempt-<n>` artifact
  and compare Linux x86_64/aarch64 bytes on the same source revision. Review
  the receipt and exact v3 capability delta, then update only the checked-in
  exporter fixture from those genuine captured bytes.
* `.github/workflows/ci.yml`, step `worker-capability-capture`, executes
  the unchanged real packaged `NativeCapabilityHandshakeE2ETest` under
  `-Pnative-runtime,full-regression`, and records its original output with
  `record-native-capability-capture.py --kind worker-inventory`. Retain
  `production-worker-capability-inventory-linux-x86_64-attempt-<n>` and
  the successful test receipt, image/library/runtime identity before
  updating its fixture. Both ordinary comparison gates then run unchanged.
  An old v2 worker inventory is still valid historical data; it is not
  permitted to execute the new v3 generated-value capability.

A generated-input witness does not by itself prove Stage member identity.
The original Stage authorization/retention owner still has to compare the
independently observed byte window and its root/member identity against
the selected physical input witness from the original published generation.
No external derivative may be elevated merely by a producer's claimed
digest, and old v2 materializations cannot satisfy that stronger proof.
