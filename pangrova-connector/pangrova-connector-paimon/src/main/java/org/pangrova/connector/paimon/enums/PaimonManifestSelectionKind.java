package org.pangrova.connector.paimon.enums;

import org.apache.paimon.Snapshot;

/** Selects the distinct official SDK manifest semantics for append and maintenance. */
public enum PaimonManifestSelectionKind {
    APPEND(Snapshot.CommitKind.APPEND, "append", false),
    APPEND_COMPACTED_BASE(Snapshot.CommitKind.APPEND, "append-after-compaction", true),
    COMPACT(Snapshot.CommitKind.COMPACT, "compaction", true),
    FIXED_PRIMARY_KEY_APPEND(Snapshot.CommitKind.APPEND, "fixed-primary-key-append", true),
    FIXED_PRIMARY_KEY_COMPACT(Snapshot.CommitKind.COMPACT, "fixed-primary-key-compaction", true),
    FIXED_MOW_APPEND(Snapshot.CommitKind.APPEND, "fixed-mow-append", true),
    FIXED_MOW_COMPACT(Snapshot.CommitKind.COMPACT, "fixed-mow-compaction", true),
    DYNAMIC_HASH_KEY_APPEND(Snapshot.CommitKind.APPEND, "dynamic-hash-key-append", true),
    DYNAMIC_HASH_KEY_COMPACT(Snapshot.CommitKind.COMPACT, "dynamic-hash-key-compaction", true),
    LOOKUP_CHANGELOG_COMPACT(Snapshot.CommitKind.COMPACT, "lookup-changelog-compaction", false),
    LOOKUP_MOR_APPEND(Snapshot.CommitKind.APPEND, "lookup-mor-append", true),
    LOOKUP_MOR_COMPACT(Snapshot.CommitKind.COMPACT, "lookup-mor-compaction", true);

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

    public boolean fixedPrimaryKey() {
        return this == FIXED_PRIMARY_KEY_APPEND || this == FIXED_PRIMARY_KEY_COMPACT;
    }

    public boolean fixedMow() {
        return this == FIXED_MOW_APPEND || this == FIXED_MOW_COMPACT;
    }

    public boolean dynamicHashKey() {
        return this == DYNAMIC_HASH_KEY_APPEND || this == DYNAMIC_HASH_KEY_COMPACT;
    }

    public boolean lookupMor() {
        return this == LOOKUP_MOR_APPEND || this == LOOKUP_MOR_COMPACT;
    }

    public boolean hasDeletionVectors() {
        return fixedMow() || lookupMor();
    }

    /** APPEND delta is additive; the original base may contain compacted history. */
    public boolean allowsDeletes(boolean base) {
        return this == COMPACT || this == FIXED_PRIMARY_KEY_COMPACT || this == FIXED_MOW_COMPACT
                || this == DYNAMIC_HASH_KEY_COMPACT || this == LOOKUP_MOR_COMPACT
                || (base && (this == APPEND_COMPACTED_BASE || this == FIXED_PRIMARY_KEY_APPEND
                        || this == FIXED_MOW_APPEND || this == DYNAMIC_HASH_KEY_APPEND || this == LOOKUP_MOR_APPEND));
    }
}
