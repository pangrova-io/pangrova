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
