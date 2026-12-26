# S40 original G6 evidence collector

This is the same existing Native product qualification runner's evidence
collector, not an alternate test crate, deployment, migration tool, or
production cutover. The exact A01–A32 definitions and minimum conditions are
copied from the approved V17 architecture design (SHA-256 recorded in the
map). Native tests are deliberately mapped as supporting evidence only.

The existing S08 workflow still runs the original locked, freshly built
seven-crate workspace including meta-common, mandatory original cases, unmodified upstream Storage
Suite, explicit 47 original methods and actual CLI. The collector is run
inside that same job, before binary cleanup, and independently verifies
the exact checkout commit/tree, original Cargo JSON build source paths,
all seven actual executable hashes and roster, aggregate log, original
mandatory gate and toolchain identity. Artifact hashes are included in
g6-native-support.json. Original exit status is unchanged, including any
abort; isolated diagnostic success cannot make the aggregate green.

Every A row retains its original full-chain requirements. VERIFIED_PARTIAL
only describes mapped Native support; MISSING_FULL_CHAIN_EVIDENCE is
never translated into PASS. In particular, dynamic signed controlled
three-node libtests do not prove a real separate-process deployment, same
production config/physical roster, actual S3/OSS/format SDK data plane,
or original old/new migration equivalence. No signed production or
private credentials are recorded. Real later evidence must be added
through actual original owner-specific runners, not hand-filled status.

record-g6.py --require-g6 currently exits nonzero on the incomplete full
gate. The ordinary Native workflow uses record-only mode in order to
preserve the independently established original Native result; this
does not make an incomplete G6 successful or authorize G7/S41/S42 switch.
