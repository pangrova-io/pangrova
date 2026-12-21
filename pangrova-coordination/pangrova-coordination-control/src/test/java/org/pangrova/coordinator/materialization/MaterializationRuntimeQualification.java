package org.pangrova.coordinator.materialization;

/** Independent actual SDK/control-plane fixture cohorts, never public capabilities. */
enum MaterializationRuntimeQualification {
    NONE, FULL, AFFECTED_KEYS, BASE_ONLY, DURABLE_HOLDS,
    DRAIN_LOCAL, DRAIN_RECOVERED, DRAIN_ZERO, DRAIN_REMOTE_ZERO,
    DRAIN_JOURNAL_LOCAL, DRAIN_JOURNAL_RECOVERED, RELEASE_ZERO, RELEASE_JOURNAL_RECOVERED,
    FULL_RELEASE_ZERO, FULL_RELEASE_JOURNAL_RECOVERED,
    ALLOCATION_FULL_LOCAL, ALLOCATION_AFFECTED_RECOVERED, ALLOCATION_AFFECTED_QUARANTINED_LOCAL, ALLOCATION_UNKNOWN,
    KERNEL_RETAINED_PLAN_FAILURE, KERNEL_RETAINED_EXECUTION_FAILURE,
    KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE, ADMITTED_QUARANTINED_HOLDS,
    PARTITION_RELEASE_CHANGED, PARTITION_RELEASE_BASE_ONLY, APPEND_RELEASE_ZERO, APPEND_RELEASE_RECOVERED, MAINTENANCE_RELEASE_ZERO, MAINTENANCE_RELEASE_RECOVERED, SUSPENDED_DYNAMIC_READ, SUSPENDED_MV_READ,
    PAUSED_REPLACEMENT_DIRECT, PAUSED_REPLACEMENT_RECOVERY, PAUSED_REPLACEMENT_STALE,
    SCHEDULE_CLAIM, SCHEDULE_CLAIM_RECOVERY, SCHEDULE_CALLBACK_FAILURE, MODE_CHANGE_COMPLETION, SOURCE_FRESHNESS,
    ORIGINAL_BASE_REOPEN, ORIGINAL_BASE_RETIREMENT, ORIGINAL_BASE_LINKED;

    boolean fullRuntime() { return this != NONE && !scheduledClaim() && !suspendedRead() && !pausedReplacement() && !modeChange() && this != SOURCE_FRESHNESS; }

    boolean affectedRuntime() { return this == AFFECTED_KEYS || this == BASE_ONLY || drainRuntime(); }

    boolean drainRuntime() {
        return this == DRAIN_LOCAL || this == DRAIN_RECOVERED || this == DRAIN_ZERO || this == DRAIN_REMOTE_ZERO
                || journalOnly() || releaseRuntime() || allocationOnly();
    }

    boolean journalOnly() {
        return this == DRAIN_JOURNAL_LOCAL || this == DRAIN_JOURNAL_RECOVERED || this == RELEASE_JOURNAL_RECOVERED || this == FULL_RELEASE_JOURNAL_RECOVERED || this == PARTITION_RELEASE_CHANGED || this == APPEND_RELEASE_RECOVERED || this == MAINTENANCE_RELEASE_RECOVERED;
    }

    boolean recovered() {
        return this == DRAIN_RECOVERED || this == DRAIN_JOURNAL_RECOVERED || this == RELEASE_JOURNAL_RECOVERED || this == FULL_RELEASE_JOURNAL_RECOVERED || this == PARTITION_RELEASE_CHANGED || this == APPEND_RELEASE_RECOVERED || this == MAINTENANCE_RELEASE_RECOVERED || this == ALLOCATION_AFFECTED_RECOVERED;
    }

    boolean zeroTasks() { return this == DRAIN_ZERO || this == DRAIN_REMOTE_ZERO || this == RELEASE_ZERO || this == FULL_RELEASE_ZERO || this == PARTITION_RELEASE_BASE_ONLY || this == APPEND_RELEASE_ZERO || this == MAINTENANCE_RELEASE_ZERO || this == ADMITTED_QUARANTINED_HOLDS || allocationOnly(); }

    boolean releaseRuntime() { return this == RELEASE_ZERO || this == RELEASE_JOURNAL_RECOVERED || fullRetained() || partitionRetained() || appendRetained() || this == ALLOCATION_AFFECTED_RECOVERED || this == ALLOCATION_AFFECTED_QUARANTINED_LOCAL || kernelRetained(); }

    boolean partitionRetained() { return this == PARTITION_RELEASE_CHANGED || this == PARTITION_RELEASE_BASE_ONLY; }

    boolean appendRetained() { return this == APPEND_RELEASE_ZERO || this == APPEND_RELEASE_RECOVERED || maintenanceRelease(); }

    boolean maintenanceRelease() { return this == MAINTENANCE_RELEASE_ZERO || this == MAINTENANCE_RELEASE_RECOVERED; }

    boolean fullRetained() {
        return this == FULL_RELEASE_ZERO || this == FULL_RELEASE_JOURNAL_RECOVERED
                || this == ALLOCATION_FULL_LOCAL || this == ALLOCATION_UNKNOWN || this == ADMITTED_QUARANTINED_HOLDS;
    }

    boolean kernelRetained() {
        return this == KERNEL_RETAINED_PLAN_FAILURE || this == KERNEL_RETAINED_EXECUTION_FAILURE
                || this == KERNEL_RETAINED_EXECUTION_FAILURE_UPGRADE;
    }

    boolean allocationOnly() {
        return this == ALLOCATION_FULL_LOCAL || this == ALLOCATION_AFFECTED_RECOVERED
                || this == ALLOCATION_AFFECTED_QUARANTINED_LOCAL || this == ALLOCATION_UNKNOWN;
    }

    boolean pausedReplacement() {
        return this == PAUSED_REPLACEMENT_DIRECT || this == PAUSED_REPLACEMENT_RECOVERY || this == PAUSED_REPLACEMENT_STALE;
    }

    boolean scheduledClaim() {
        return this == SCHEDULE_CLAIM || this == SCHEDULE_CLAIM_RECOVERY || this == SCHEDULE_CALLBACK_FAILURE;
    }

    boolean modeChange() { return this == MODE_CHANGE_COMPLETION; }

    boolean suspendedRead() { return this == SUSPENDED_DYNAMIC_READ || this == SUSPENDED_MV_READ; }
}
