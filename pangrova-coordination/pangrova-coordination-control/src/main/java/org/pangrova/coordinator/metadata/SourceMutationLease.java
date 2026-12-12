package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;

/** Current execution ownership for one exact metadata mutation stage or observation. */
record SourceMutationLease(ExecutionOwnerIdentity owner, long epoch, long deadline, Runnable requireCurrent) {}
