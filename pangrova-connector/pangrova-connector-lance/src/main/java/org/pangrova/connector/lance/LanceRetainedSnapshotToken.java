package org.pangrova.connector.lance;

import java.util.HexFormat;
import java.util.regex.Pattern;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;

/** Logical version plus immutable accepted membership; never a path, schema hash alias, or execution selector. */
record LanceRetainedSnapshotToken(long version, String membershipId, String manifestSha256) {
    private static final String PREFIX = "lance-retained-v1:";
    private static final Pattern TOKEN = Pattern.compile(PREFIX + "([1-9][0-9]{0,18}):([0-9a-f]{64}):([0-9a-f]{64})");

    LanceRetainedSnapshotToken {
        if (version <= 0 || !Sha256Digests.isSha256Hex(membershipId) || !Sha256Digests.isSha256Hex(manifestSha256)) {
            throw new IllegalArgumentException("Invalid retained Lance identity");
        }
    }

    static LanceRetainedSnapshotToken from(AcceptedSourceSnapshot accepted) {
        return new LanceRetainedSnapshotToken(accepted.version(), accepted.membershipId(),
                HexFormat.of().formatHex(accepted.manifestSha256()));
    }

    static LanceRetainedSnapshotToken parse(String token) {
        var match = TOKEN.matcher(token);
        if (!match.matches()) throw new IllegalArgumentException("Exact retained Lance token is required");
        return new LanceRetainedSnapshotToken(Long.parseLong(match.group(1)), match.group(2), match.group(3));
    }

    static boolean retained(String token) { return token.startsWith(PREFIX); }

    static boolean legacyNumeric(String token) {
        try {
            long version = Long.parseLong(token);
            return version > 0 && Long.toString(version).equals(token);
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    String value() { return PREFIX + version + ":" + membershipId + ":" + manifestSha256; }

    // Matches the existing LanceSnapshotResolver.Selection.sourceIdentity() protected read contract.
    String readIdentity() { return "lance-v1:" + membershipId + ":" + manifestSha256; }

    SourceRetentionIdentity proof(String schemaSha256) {
        return new SourceRetentionIdentity(version, membershipId, manifestSha256, schemaSha256);
    }
}
