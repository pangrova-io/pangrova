package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static org.pangrova.common.validation.Preconditions.requireText;

/** The independent durable Training Dataset lifecycle, not a second export engine. */
@Internal
public interface TrainingDatasetLifecycleStore {
    String ORDER_VERSION = "artifact-manifest-order-v1";
    int MAX_INDEX_PAGE_OBJECTS = 256;

    enum State { DEFINED, PUBLISHING, PUBLISHED, FAILED, RETIRING, RETIRED }

    enum PinState { ABSENT, INTENDED, PINNED, RELEASING, RELEASED }

    enum ReadState { PREPARING, ACTIVE, CLOSING, DRAINED }

    record Key(TrainingDatasetId id, long version) {
        public Key {
            Objects.requireNonNull(id);
            if (version <= 0) {
                throw new IllegalArgumentException("Training Dataset version must be positive");
            }
        }
    }

    /** Exact connector identity captured by the authenticated compiler, not a caller-provided URI. */
    record Source(String id, String snapshot, String format, String uuid, String location, String schemaFingerprint) {
        public Source {
            requireText(id, "source id");
            requireText(snapshot, "source snapshot");
            requireText(format, "source format");
            requireText(uuid, "source UUID");
            requireText(location, "source location");
            requireText(schemaFingerprint, "source schema fingerprint");
        }
    }

    record Definition(Key key, Source source, List<String> columns, String outputSchemaBase64,
                      String outputSchemaSha256, Instant retentionUntil, String pinOwner) {
        public Definition {
            Objects.requireNonNull(key);
            Objects.requireNonNull(source);
            columns = List.copyOf(columns);
            requireColumns(columns);
            requireText(outputSchemaBase64, "output schema");
            requireDigest(outputSchemaSha256);
            byte[] schema = java.util.Base64.getDecoder().decode(outputSchemaBase64);
            if (schema.length == 0 || !org.pangrova.common.crypto.Sha256Digests.sha256Hex(schema)
                    .equals(outputSchemaSha256)) {
                throw new IllegalArgumentException("Training Dataset output schema checksum differs");
            }
            Objects.requireNonNull(retentionUntil);
            requireText(pinOwner, "pin owner");
        }
    }

    record Intent(String principal, DeferredAuthorizationScope authorizationScope) {
        public Intent {
            requireText(principal, "publication principal");
            Objects.requireNonNull(authorizationScope);
        }
    }

    record Export(String artifactId, String generation, String jobId, String storageAuthorityBase64) {
        public Export {
            requireText(artifactId, "artifact id");
            requireText(generation, "generation");
            requireText(jobId, "job id");
            requireText(storageAuthorityBase64, "storage authority");
            if (java.util.Base64.getDecoder().decode(storageAuthorityBase64).length == 0) {
                throw new IllegalArgumentException("Training Dataset export requires exact storage authority");
            }
        }
    }

    record Published(String manifestSha256, String schemaSha256, long rowCount,
                     long objectCount, long totalBytes, Instant publishedAt) {
        public Published {
            requireDigest(manifestSha256);
            requireDigest(schemaSha256);
            if (rowCount < 0 || objectCount < 0 || totalBytes < 0) {
                throw new IllegalArgumentException("Invalid published row/object/byte counts");
            }
            Objects.requireNonNull(publishedAt);
        }
    }

    record Version(Definition definition, State state, PinState pinState, Optional<Intent> intent,
                   Optional<Export> export, Optional<Published> published) {
        public Version {
            Objects.requireNonNull(definition);
            Objects.requireNonNull(state);
            Objects.requireNonNull(pinState);
            Objects.requireNonNull(intent);
            Objects.requireNonNull(export);
            Objects.requireNonNull(published);
            if (state == State.PUBLISHED && (pinState != PinState.PINNED || intent.isEmpty()
                    || export.isEmpty() || published.isEmpty())) {
                throw new IllegalArgumentException("Published Training Dataset authority is incomplete");
            }
        }
    }

    record ReadRequest(Key key, String manifestSha256, String principal, String readId,
                       long start, long stop, List<String> columns, String workerId,
                       String workerIncarnation, String ownerId, String ownerIncarnation,
                       long ownerFence, Instant expiresAt) {
        public ReadRequest {
            Objects.requireNonNull(key);
            requireDigest(manifestSha256);
            requireText(principal, "read principal");
            requireText(readId, "read id");
            requireText(workerId, "worker id");
            requireText(workerIncarnation, "worker incarnation");
            requireText(ownerId, "execution owner");
            requireText(ownerIncarnation, "execution owner incarnation");
            if (start < 0 || stop < start || ownerFence <= 0) {
                throw new IllegalArgumentException("Invalid Training Dataset read bounds");
            }
            columns = List.copyOf(columns);
            requireColumns(columns);
            Objects.requireNonNull(expiresAt);
        }
    }

    record ReadLease(ReadRequest request, String generation, ReadState state) {
        public ReadLease {
            Objects.requireNonNull(request);
            requireText(generation, "generation");
            Objects.requireNonNull(state);
        }
    }

    /** Creates definition and lifecycle together or returns the identical existing definition. */
    Version create(TrainingDatasetVersion catalogVersion, Definition definition, boolean ifNotExists, Instant now);

    Optional<Version> find(Key key);

    record ArtifactReclaim(String jobId, String pageId, String objectId, String uri, long sizeBytes,
                           String checksumSha256, String s3VersionId) {
        public ArtifactReclaim {
            requireText(jobId, "job id");
            requireText(pageId, "page id");
            requireText(objectId, "object id");
            requireText(uri, "object uri");
            requireText(s3VersionId, "backend version");
            requireDigest(checksumSha256);
            if (sizeBytes <= 0 || !uri.startsWith("s3://") || s3VersionId.equals("null")) {
                throw new IllegalArgumentException("Artifact reclaim requires an exact version receipt");
            }
        }
    }

    /** Bounded exact receipt cohort; only after both source and execution lifetimes have drained. */
    List<ArtifactReclaim> artifactReclaimCandidates(Key key, int limit, Instant now);

    /** Records only the exact verified deleted version; idempotent after transport uncertainty. */
    boolean recordArtifactReclaimed(Key key, ArtifactReclaim receipt, Instant now);

    /** Completes retirement only after all proven objects are reclaimed, with no ambiguous prior attempts. */
    Version finishRetirement(Key key, Instant now);

    /** Prevents one unresolved hold from starving other bounded maintenance candidates. */
    void deferRetention(Key key, Instant nextAttempt);

    /** Exact registered generic export; never routes a caller-supplied URI. */
    Optional<Version> findExport(String tenantId, String jobId);

    /** Bounded generic export completions awaiting their independent catalog publication. */
    List<Key> publicationCandidates(int limit, Instant now);

    void deferPublication(Key key, Instant nextAttempt);

    /** Bounded expired lifecycle cohort; includes unresolved external effects for operator visibility. */
    List<Key> retentionCandidates(int limit, Instant now);

    /** Transitions after the retention deadline and only when all known read/build ownership has drained. */
    Optional<Version> claimSourceRelease(Key key, Instant now);

    /** Records the exact completed source mutation; artifact reclaim remains a separate obligation. */
    Version markSourceReleased(Key key, String pinOwner, Instant now);

    /** Persist the exact reauthorized intent before any connector effect. */
    Version reservePublication(Key key, Intent intent, Instant now);

    /** Reauthorize after the connector confirms the pin; stale/retired authority fails closed. */
    Version markPinned(Key key, Intent intent, java.util.function.Consumer<Definition> pinEffect, Instant now);

    /** Atomically binds the exact PINNED intent, generic export job, graph, and catalog association. */
    Version bindExport(Key key, CatalogExportRequest request, GenerationJob job,
                       GenerationDispatchSpec dispatch, List<GenerationPage> pages,
                       String storageAuthorityBase64, Instant now);

    /** Marks the dataset published only if the generic export's immutable publication exists. */
    Version markPublished(Key key, GenerationManifest manifest, Intent intent, Instant now);

    /** One bounded verified page; offsets are local half-open intervals in exact immutable objects. */
    record IndexedRange(GenerationOutput output, long start, long stop) {
        public IndexedRange {
            Objects.requireNonNull(output);
            if (start < 0 || stop <= start || stop > output.rowCount()) {
                throw new IllegalArgumentException("Invalid indexed Training Dataset range");
            }
        }
    }

    record IndexedPage(long stop, long fullObjectBytes, List<IndexedRange> ranges) {
        public IndexedPage {
            ranges = List.copyOf(ranges);
            if (stop < 0 || fullObjectBytes <= 0 || ranges.isEmpty()
                    || ranges.stream().mapToLong(range -> range.output().sizeBytes())
                            .reduce(0, Math::addExact) != fullObjectBytes) {
                throw new IllegalArgumentException("Invalid indexed Training Dataset page");
            }
        }
    }

    /** Revalidates current publication and retrieves only one bounded contiguous immutable page. */
    IndexedPage indexedPage(Key key, GenerationManifest manifest, Intent intent, long start, long stop,
                            long maxBytes, int maxObjects, Instant now);

    Version markFailed(Key key, String jobId, Instant now);

    /** Stops new reads. Existing leases and the retention promise remain live. */
    Version retire(Key key, Instant now);

    /** Authorizes and acquires the exact live version, serialized against retirement. */
    ReadLease prepareRead(ReadRequest request, Intent intent, Instant now);

    Optional<ReadLease> findRead(String tenantId, String readId);

    /** Internal recovered-drain lookup of the server-generated globally unique execution ID. */
    Optional<ReadLease> findReadByExecution(String readId);

    /** Makes a prepared worker response visible only while its read is still open. */
    boolean activateRead(ReadRequest request, Instant now);

    /** Idempotent client request. Never implies physical drain. */
    Optional<ReadLease> requestClose(String tenantId, String readId, String principal, Instant now);

    /**
     * Accepts exact authenticated Worker drain or local proven no-send retirement only.
     * False means no lease exists after the same version-row serialization as prepare;
     * a mismatched existing lease is rejected, never treated as absence.
     */
    boolean recordDrained(ReadRequest request, Instant now);

    private static void requireColumns(List<String> columns) {
        if (columns.isEmpty() || columns.stream().anyMatch(String::isBlank)
                || new java.util.HashSet<>(columns).size() != columns.size()) {
            throw new IllegalArgumentException("Training Dataset columns must be non-empty and unique");
        }
    }

    private static void requireDigest(String digest) {
        if (digest == null || !digest.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Training Dataset digest must be canonical SHA-256");
        }
    }
}
