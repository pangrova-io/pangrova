# S40 original G6 evidence collector

This is the same existing Native product qualification runner's evidence
collector, not an alternate test crate, deployment, migration tool, or
production cutover. The exact A01–A32 definitions and minimum conditions are
copied from the approved V17 architecture design (SHA-256 recorded in the
map). Native tests are deliberately mapped as supporting evidence only.

The storage job builds the locked nine-crate workspace and the actual CLI.
Before executing library tests, it records each fresh executable and its
source. After execution, `record-g6.py --require-native` checks the checkout,
toolchain, executable hashes, mandatory cases and aggregate result. It saves
`g6-native-support.json` even on a failed Cargo run. A nonzero Cargo result
is preserved. Missing or invalid evidence fails an otherwise successful run.

Every A row retains its original full-chain requirements. VERIFIED_PARTIAL
only describes mapped Native support; MISSING_FULL_CHAIN_EVIDENCE is
never translated into PASS. In particular, dynamic signed controlled
three-node libtests do not prove a real separate-process deployment, same
production config/physical roster, actual S3/OSS/format SDK data plane,
or original old/new migration equivalence. No signed production or
private credentials are recorded. Real later evidence must be added
through actual original owner-specific runners, not hand-filled status.

Use `--require-g6` for full qualification. It fails while full-chain evidence
is incomplete. Without either flag the command only records evidence.
