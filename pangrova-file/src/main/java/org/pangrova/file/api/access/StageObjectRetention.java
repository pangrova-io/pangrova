package org.pangrova.file.api.access;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Fixed-horizon proof for one authorized external Stage object; neither a read grant nor a delete right. */
@Internal
public final class StageObjectRetention {
    /** The signed Worker/provider window must close before the Coordinator HTTP wait. */
    public static final Duration IO_TIMEOUT = Duration.ofSeconds(25);

    private StageObjectRetention() {}

    /** The concrete version and byte identity must be captured before requesting a proof. */
    public record Challenge(ExactObjectRevision revision, String contentSha256, long retainThroughEpochMillis) {
        /** Upper bound on freshly hashing an object in the inline proof route, not on a signed window. */
        public static final long MAX_INLINE_PROOF_BYTES = 32L * 1024 * 1024;

        private static final long MAX_RETAIN_THROUGH_EPOCH_MILLIS = 253_402_300_799_999L;

        public Challenge {
            Objects.requireNonNull(revision);
            Sha256Digests.requireSha256(contentSha256, "Stage object checksum");
            if (retainThroughEpochMillis <= 0 || retainThroughEpochMillis > MAX_RETAIN_THROUGH_EPOCH_MILLIS) {
                throw new IllegalArgumentException("Invalid bounded external Stage retention challenge");
            }
        }

        /** Applies only when the original owner has asked the Worker to digest the entire provider object. */
        public void requireInlineProofBudget() {
            if (revision.sizeBytes() > MAX_INLINE_PROOF_BYTES) {
                throw new IllegalArgumentException("External Stage object exceeds the inline retention proof budget");
            }
        }

        @Override
        public String toString() {
            return "StageObjectRetention.Challenge[identity=REDACTED]";
        }
    }

    /** A single bounded window; its absolute offset is signed, never substituted by an HTTP range. */
    public record Window(long offset, int length) {
        public static final int MAX_BYTES = 64 * 1024;

        public Window {
            if (offset < 0 || length <= 0 || length > MAX_BYTES) {
                throw new IllegalArgumentException("Invalid bounded retained media window");
            }
        }

        public void requireExtent(ExactObjectRevision object) {
            if (offset > object.sizeBytes() || length > object.sizeBytes() - offset) {
                throw new IllegalArgumentException("Retained media window exceeds its original object");
            }
        }
    }

    /** Worker evidence binds the exact bounded response and its original immutable object. */
    public record JoinedWindow(Challenge challenge, Window window, byte[] bytes, String windowSha256) {
        public JoinedWindow {
            Objects.requireNonNull(challenge);
            Objects.requireNonNull(window).requireExtent(challenge.revision());
            bytes = bytes.clone();
            if (bytes.length != window.length()
                    || !Sha256Digests.equalSha256(windowSha256, Sha256Digests.sha256Hex(bytes))) {
                throw new IllegalArgumentException("Retained media window bytes differ from the exact response");
            }
        }

        @Override public byte[] bytes() {
            return bytes.clone();
        }

        /** Requires this exact immutable response to match the admitted challenge and window. */
        public JoinedWindow require(Challenge original, Window selected) {
            if (!challenge.equals(original) || !window.equals(selected)) {
                throw new IllegalArgumentException("Worker response differs from the admitted Stage media window");
            }
            return this;
        }

        @Override public String toString() {
            return "StageObjectRetention.JoinedWindow[identity=REDACTED]";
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

        /** Selects only the public routing options that form the storage fence. */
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

        /** Requires positive evidence for the exact independently admitted revision. */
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
