package org.pangrova.connector.paimon.enums;

import org.apache.paimon.Snapshot;

/** Selects the distinct official SDK manifest semantics for append and maintenance. */
public enum PaimonManifestSelectionKind {
    APPEND(Snapshot.CommitKind.APPEND, "append"),
    COMPACT(Snapshot.CommitKind.COMPACT, "compaction");

    private final Snapshot.CommitKind commitKind;
    private final String label;

    PaimonManifestSelectionKind(Snapshot.CommitKind commitKind, String label) {
        this.commitKind = commitKind;
        this.label = label;
    }

    public Snapshot.CommitKind commitKind() { return commitKind; }

    public String label() { return label; }
}
