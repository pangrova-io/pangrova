# S36 bare-metal qualification runner

`run-s36-qualification.py` executes the real single-host MetaServer deployment
qualification at the current clean worktree commit.

```bash
# Use Python 3.11+, the pinned Rust 1.98.1 toolchain, cargo, openssl,
# ssh-keygen and the workspace's protoc in PROTOC.
python3 -B .pangrova/metastore-v17/qualification/s36/run-s36-qualification.py \
  --evidence-out /tmp/s36-qualification.json
```

The runner performs the following steps.

1. verifies the exact source commit/tree and builds the release `meta-server`;
2. packages the deterministic release archive three times with
   `deploy/release/package-meta-release.py assemble` and asserts identical bytes;
3. generates an ephemeral offline Ed25519 key with `ssh-keygen`, signs the archive,
   verifies it with `deploy/release/verify-meta-release.py` including the exact
   source tree, and asserts a tampered archive copy is rejected;
4. extracts the verified archive, stages the canonical bare-metal host layout with
   `/usr/local/bin/meta-server`, systemd unit/env and probe configuration through
   `deploy/bare-metal/pangrova-meta/provision.py` with explicit root probe epochs
   and revision, and validates the staged config, env and unit;
5. executes `bare_metal_process_qualification` and
   `remote_target_process_qualification` in `--release` mode with
   `PANGROVA_META_TEST_BINARY` pointing at the staged release-artifact binary and
   `PANGROVA_META_RELEASE_BINARY_SHA256` pinning its digest. Both suites verify
   `--version`, binary SHA-256 and the running process executable identity.

The evidence JSON records the exact commit, binary/archive SHA-256, commands,
timings, test counts and measured RSS/disk lines. The ephemeral signing key,
fixture certificates and logs exist only in the temporary work directory (or
`--work-dir`) and are never committed. Keep both output paths outside the source
checkout. The results cover single-host process behavior and packaging.
Independent failure domains and deployment cutover require separate evidence.

Current reports carry `voterEvidenceSchema: 2`. The runner records the staged
`--version` and requires a separate `RELEASE_IDENTITY schema=2` with that
version and SHA-256 for each three- and five-voter campaign. Each Rust test
verifies the binary before starting any voter, including in an exact soak
that skips the single-voter test. Fresh, rejoined and restarted processes
must run the expected executable. Earlier reports without this identity,
the per-voter inventories or the second soak restart remain historical
evidence only. The runner rejects them as proof of the current campaign.

The regular bare-metal suite must pass the single-voter, three-voter,
five-voter and RPC-mount tests. The remote-target suite must pass the
three-voter activation and restart test. Each suite must report the staged
release digest. Additional tests may run. Missing, filtered, ignored or
duplicate test results invalidate a regular suite. Using `--skip-remote`
omits the remote-target suite and provides no evidence for it.
Each regular suite has a 1800-second timeout. All process suites use a
private temporary directory and process group. A timeout terminates the
group, preserves partial measurements and fails the runner.

Both short and extended campaigns check the measured workload against the
actual operations. After two initial writes, three voters perform 50 ReadIndex
calls and ten more writes, while five voters perform 25 calls and five more
writes. Restart must verify all 12 or seven acknowledgements respectively.
Minority proposals are tracked separately because a proposal can commit
after quorum returns. The runner checks the leader, restart times, applied
indices, positive active generations and final acknowledgement counts on
every replica. Reported throughput must agree with counts and elapsed time
within the printed precision. Latency percentiles must be ordered and fit
inside the measured interval.

## Optional voter soak

The regular suites always run first with their original short test selection.
Each three- and five-voter test checks minority write and status responses,
resolves uncertain outcomes after quorum returns, kills all voters, restarts
them with `serve` and verifies every acknowledged operation. After shutdown
each local database must contain the expected actor, process index and receipt
in its active generation. Each acknowledged or subsequently resolved commit
must also match its retained typed Raft command and original intent. Every
`INVENTORY` must agree on the signed Genesis identity, exact applied membership
and full last acknowledged LogId. The test checks local applied and tail
markers against their entries. It checks the optional durable commit marker
and selected snapshot against local log entries when present and records
`none` when absent. These fixtures keep the original signed retention fence
in place. A selected snapshot does not prove that a node installed it during
recovery. The default post-restart read phase lasts one second
and reports `CONVERGENCE`.

For one hour per topology, set `--voter-soak-seconds 3600`. The environment
variable `PANGROVA_META_VOTER_SOAK_SECONDS` has the same effect. To schedule
the two topologies independently, supply either or both individual options.

```bash
python3 -B .pangrova/metastore-v17/qualification/s36/run-s36-qualification.py \
  --three-voter-soak-seconds 3600 --five-voter-soak-seconds 86400 \
  --work-dir /tmp/s36-voter-run --evidence-out /tmp/s36-voter-run.json
```

Use an empty work directory. Choose one source of settings. Mixed settings and
durations outside 1–604800 integer seconds fail before the build. Each selected
topology runs once more in its own fresh fixture with the same staged binary.
Runs are serial. The timeout for each additional Cargo invocation is the
requested duration plus 1800 seconds for startup, failover, recovery and checks.
A timeout stops the invocation's process group and fails the runner.

The observed interval covers read-heavy traffic after restart. Each pair
performs a strong route read and a status lookup with a fresh deadline.
The short convergence check runs those calls serially. An explicit soak
issues them concurrently on independent mTLS connections. Each new write
also runs concurrently with a status read of the previous acknowledged
operation. The runner verifies this extra `concurrent_status` count separately
from latency and pair counts.
The signed fixture budgets cap new actor writes at eight per interval, spaced
across the run and each issued with a fresh operation and deadline. The
requested duration is a minimum. If a slow read crosses a write slot, the
campaign finishes each unsent write once and completes a read pair after
each write. The measured interval and throughput include this extra time.
The overall timeout still applies. The report
counts all pairs for throughput and retains at most 4096 evenly spaced samples
for latency percentiles. Before recording another pair at capacity, the
sampler keeps every second entry and doubles the sampling stride. The runner
checks the exact resulting sample count. Aggregate voter RSS and disk
bytes are sampled at the start, approximately every minute and at the end.
Progress samples must
show increasing completed pairs, a nondecreasing write count and positive
resource usage. Each reported peak must match the largest recorded value.
A gap of two sampling periods (120 seconds) or longer fails
the evidence check, including gaps at either end.

After each explicit interval the test verifies the full ledger, kills all
voters a second time with SIGKILL and starts them with `serve`. The resulting
`RECOVERY` measurement must include every acknowledged write from the
interval. The final offline inspection then covers those writes on every
replica. This read-heavy campaign does not measure sustained write saturation,
force a snapshot install, or establish availability across physical hosts.

Each `voterSoaks` entry in the JSON records the requested duration and status.
`PASSED` requires the exact test, the full interval and every replica check.
`FAILED` and `TIMED_OUT` retain partial measurements. Failure stops subsequent
runs, leaving `NOT_RUN` for requested work and `NOT_REQUESTED` for omitted
topologies. `runnerCompleted` describes only the requested execution. A short
run cannot establish 24-hour, 72-hour or seven-day stability.
