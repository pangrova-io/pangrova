package org.pangrova.connector.paimon.enums;

import org.apache.paimon.Snapshot;

/** Selects the distinct official SDK manifest semantics for append and maintenance. */
public enum PaimonManifestSelectionKind {
    APPEND(Snapshot.CommitKind.APPEND, "append", false),
    APPEND_COMPACTED_BASE(Snapshot.CommitKind.APPEND, "append-after-compaction", true),
    COMPACT(Snapshot.CommitKind.COMPACT, "compaction", true);

    private final Snapshot.CommitKind commitKind;
    private final String label;
    private final boolean mergesHistory;

    PaimonManifestSelectionKind(Snapshot.CommitKind commitKind, String label, boolean mergesHistory) {
        this.commitKind = commitKind;
        this.label = label;
        this.mergesHistory = mergesHistory;
    }

    public Snapshot.CommitKind commitKind() { return commitKind; }

    public String label() { return label; }
    public boolean mergesHistory() { return mergesHistory; }

    /** APPEND delta is always additive, even when its original base has accepted compaction history. */
    public boolean allowsDeletes(boolean base) {
        return this == COMPACT || (base && this == APPEND_COMPACTED_BASE);
    }
}
