# Owned Native read-region qualification

Run `./run.sh` with a C++20 compiler. This compiles the actual shared retained
pool-buffer, nonthrowing completed-batch publication, bounded range planner
and cumulative task byte owner. It verifies an actual 8 MiB allocated payload
stays with its original pool until final release, ordinary allocation failure
does not partially publish caller output, and a logical 96 MiB + 17 range at
a 100 GiB offset uses thirteen calls of at most 8 MiB. No physical 100 GiB
transfer, full Folly/Velox integration or real provider claim is made. The
Native gtests separately exercise the actual local filesystem and Velox leaf
pool when those dependencies are available.

The actual file-descriptor fixture also compares the existing separate
reservation/start with the combined immediately-adjacent call admission:
one and four threads each read 100,000 real 4 KiB local ranges per thread per
sample with identical byte/call counters. Five paired measurements alternate
the order and report local median wall and process CPU times (not a provider
or Velox throughput benchmark). The fixture verifies ordinary metadata, EOF
failure, grant admission, cancellation and joined drain behavior.

The complete owning-region preflight fixture uses an actual 36-byte local
file. An invalid later original range now causes zero payload admission or
read, while a genuine short backend response after valid original bounds
still retains earlier joined range accounting. Run `./run.sh region-preflight`
for only this small fixture.


The shared borrowed payload transfer also reads an actual 19 MiB + 137-byte
local file interval into one existing caller allocation in three joined
ranges of at most 8 MiB. It checks all output bytes and exact cumulative
accounting, including a separate observed provider view copied to the
caller span. Run `./run.sh bounded-payload` for only this component. The Native
gtest exercises the corresponding production `TaskBudgetReadFile::pread`
through the actual Velox local filesystem; compile/run its CI target
separately when the pinned Velox/Folly toolchain is available.


The same actual large local file exercises POSIX `preadv` with a 3 MiB skipped
interval crossing a group boundary. Three bounded coalesced groups preserve
both payload destinations and their logical offsets, with one reservation
covering the original span (including skips). An ordinary EOF short read
returns the actually joined prefix without a later provider call. The Native
Velox local-filesystem gtest covers the corresponding synchronous and
already-joined asynchronous-result wrapper paths. No actual S3 or full
Native provider throughput claim is made by this component.

The exact-version borrowed-vector path does not fetch coalesced gaps, in
contrast to the ordinary ReadFile backend contract above. Its actual local
file test combines adjacent small destinations within a 64 KiB task-pool
scratch allocation and 1024 descriptor limit; a large destination still
reads directly in at most 8 MiB joined windows. It checks 3,077 former calls
reduce to seven actual pread calls, verifies every returned byte, proves no
skip was read or charged, and charges/releases all scratch to the same
original task owner. A zero-headroom pool retains the ordinary direct-read
path without reissuing provider calls. This is a scoped component request-count result, not a
Native provider or query throughput benchmark. The Native exact-source
gtest separately covers the adapter wiring when Velox is available.
