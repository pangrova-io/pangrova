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
