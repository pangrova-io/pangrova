# Native exact candidate rescoring qualification

Run `./run.sh` with a C++20 compiler. This compiles the actual shared exact
rescoring component used by the unfiltered DiskANN, HNSW and IVF-PQ paths.
It reads real immutable raw-vector and physical-row locator companion files
with 8,192 vectors and 3,087 selected candidates, including dense and sparse
node ranges. All three metrics are independently scored and ordered by
physical position, including ties. Both locator ownership paths are checked
for the exact same top-37 and ordinary cancellation releases their
transient owner-charged allocations.

Only contiguous selected ordinals share an exact read: no additional
candidate bytes enter the rank and the read scratch is bounded to 64 KiB
or one naturally wider vector. The existing candidate/exploration and
top-K limits remain unchanged. This local component is not a Native
Worker, ANN recall, real-provider or end-to-end speed qualification;
the genuine graph/candidate and Worker tests remain separate.
