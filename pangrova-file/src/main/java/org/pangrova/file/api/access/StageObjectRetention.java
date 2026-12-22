package org.pangrova.file.api.access;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Fixed-horizon proof for one authorized external Stage object; neither a read grant nor a delete right. */
@Internal
public final class StageObjectRetention {
    private StageObjectRetention() {}

    /** The concrete version and byte identity must be captured before requesting a proof. */
    public record Challenge(ExactObjectRevision revision, String contentSha256, long retainThroughEpochMillis) {
        public static final long MAX_OBJECT_BYTES = 32L * 1024 * 1024;

        public Challenge {
            Objects.requireNonNull(revision);
            Sha256Digests.requireSha256(contentSha256, "Stage object checksum");
            if (revision.sizeBytes() > MAX_OBJECT_BYTES || retainThroughEpochMillis <= 0
                    || retainThroughEpochMillis > 253_402_300_799_999L) {
                throw new IllegalArgumentException("Invalid bounded external Stage retention challenge");
            }
        }

        @Override
        public String toString() {
            return "StageObjectRetention.Challenge[identity=REDACTED]";
        }
    }

    /** Exactly the non-secret S3 options that participate in versioned object routing identity. */
    public record StorageFence(Map<String, String> options) {
        private static final Set<String> KEYS = Set.of(StorageProfile.EXPECTED_BUCKET_OWNER,
                StorageProfile.SSE_TYPE, StorageProfile.SSE_KEY);

        public StorageFence {
            options = Map.copyOf(options);
            if (!KEYS.containsAll(options.keySet())) {
                throw new IllegalArgumentException("Retention proof cannot carry private profile options");
            }
        }

        public static StorageFence from(StorageProfile profile) {
            var routes = new java.util.TreeMap<String, String>();
            KEYS.forEach(key -> {
                if (profile.options().containsKey(key)) routes.put(key, profile.options().get(key));
            });
            return new StorageFence(routes);
        }
    }

    /** Positive response from the Worker, never constructed from claimant metadata alone. */
    public record Proof(Challenge challenge, long retainedUntilEpochMillis) {
        public Proof {
            Objects.requireNonNull(challenge);
            if (retainedUntilEpochMillis < challenge.retainThroughEpochMillis()) {
                throw new IllegalArgumentException("Stage object does not cover the requested retention horizon");
            }
        }

        public Proof require(Challenge expected) {
            if (!challenge.equals(expected)) {
                throw new IllegalArgumentException("Retention receipt differs from the admitted Stage object");
            }
            return this;
        }

        @Override
        public String toString() {
            return "StageObjectRetention.Proof[identity=REDACTED]";
        }
    }
}
