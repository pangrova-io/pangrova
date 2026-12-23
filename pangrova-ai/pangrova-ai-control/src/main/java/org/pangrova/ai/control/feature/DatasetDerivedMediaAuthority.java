package org.pangrova.ai.control.feature;

import org.pangrova.common.crypto.Sha256Digests;

/** Current authorization coverage for the exact recipe of an original pending Dataset publication. */
public record DatasetDerivedMediaAuthority(long revision, String subjectSha256, long generation,
        int inputPages, int predecessorPages, int inputChecked, int predecessorChecked, int managedInputPage) {
    public DatasetDerivedMediaAuthority {
        int limit = (DatasetMediaPageDeclaration.MAX_MEMBERS + DatasetExternalMediaManifest.MAX_PAGE_MEMBERS - 1)
                / DatasetExternalMediaManifest.MAX_PAGE_MEMBERS;
        if (revision <= 0 || generation <= 0 || inputPages < 0 || inputPages > limit
                || predecessorPages < 0 || predecessorPages > limit || inputChecked < 0 || inputChecked > inputPages
                || predecessorChecked < 0 || predecessorChecked > predecessorPages
                || (inputChecked < inputPages && predecessorChecked != 0)
                || managedInputPage < -1 || managedInputPage >= inputChecked) {
            throw new IllegalArgumentException("Invalid original derived media authority progress");
        }
        Sha256Digests.requireSha256(subjectSha256, "derived media authority subject");
    }

    public boolean complete() {
        return inputChecked == inputPages && predecessorChecked == predecessorPages;
    }

    /** A predecessor is audit ancestry, never an alternate source of derived output bytes. */
    public enum Role { INPUT, PREDECESSOR }

    public record Cursor(Role role, int ordinal) {
        public Cursor {
            java.util.Objects.requireNonNull(role);
            if (ordinal < 0) throw new IllegalArgumentException("Invalid derived media page ordinal");
        }
    }

    public Cursor next() {
        if (inputChecked < inputPages) return new Cursor(Role.INPUT, inputChecked);
        if (predecessorChecked < predecessorPages) return new Cursor(Role.PREDECESSOR, predecessorChecked);
        throw new IllegalStateException("All original derived media authority pages are checked");
    }
}
