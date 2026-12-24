package org.pangrova.ai.control.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Map;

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

    /** Effective authenticated Stage subject, independent of token renewal time. */
    public static String subjectSha256(UserIdentity subject) {
        var canonical = CanonicalJsonMapper.readValueUnchecked(CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "principal", subject.principal(), "groups", subject.groups().stream().sorted().toList(),
                "attributes", subject.attributes())), com.fasterxml.jackson.databind.JsonNode.class);
        return DatasetDefinitionJson.fragmentSha256(canonical);
    }

    public boolean complete() {
        return inputChecked == inputPages && predecessorChecked == predecessorPages;
    }

    /** The fixed current-generation identity retained by the original, exact read lease. */
    public record DerivedMediaReadIdentity(String subjectSha256, long revision, long generation) {
        public DerivedMediaReadIdentity {
            Sha256Digests.requireSha256(subjectSha256, "derived read subject");
            if (revision <= 0 || generation <= 0) {
                throw new IllegalArgumentException("Invalid derived read authority identity");
            }
        }

        public static DerivedMediaReadIdentity of(DatasetDerivedMediaAuthority authority) {
            if (!authority.complete()) throw new IllegalArgumentException("Incomplete derived read authority");
            return new DerivedMediaReadIdentity(
                    authority.subjectSha256(), authority.revision(), authority.generation());
        }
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
