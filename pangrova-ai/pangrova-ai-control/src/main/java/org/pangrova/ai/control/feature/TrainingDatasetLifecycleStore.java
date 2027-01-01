package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.ExactObjectReclaimEvidence;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.security.api.authorization.AuthorizationPublication;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.common.validation.Preconditions.requireText;

/** The independent durable Training Dataset lifecycle, not a second export engine. */
@Internal
public interface TrainingDatasetLifecycleStore extends TrainingDatasetDefinitions, AuthorizationPublication.Participant {
    String ORDER_VERSION = "artifact-manifest-order-v1";
    int MAX_INDEX_PAGE_OBJECTS = 256;

    /** Immutable per-source release admission; returned only after all durable read/export fences drain. */
    record SourceReleaseClaim(Key key, DatasetSourceHold hold, java.util.UUID claimId,
                              TrainingDatasetReleaseAction action, Instant claimedAt) {
        public SourceReleaseClaim {
            Objects.requireNonNull(key);
            Objects.requireNonNull(hold);
            Objects.requireNonNull(claimId);
            Objects.requireNonNull(action);
            Objects.requireNonNull(claimedAt);
        }
    }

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
                      String outputSchemaSha256, Instant retentionUntil, String pinOwner,
                      TrainingDatasetReadStrategy strategy, String sourceCatalogSha256, boolean
                          privateSingletonQualification,
                      boolean publicSourceVector) {
        public Definition(Key key, Source source, List<String> columns, String outputSchemaBase64,
                String outputSchemaSha256, Instant retentionUntil, String pinOwner,
                TrainingDatasetReadStrategy strategy, String sourceCatalogSha256, boolean
                    privateSingletonQualification) {
            this(key, source, columns, outputSchemaBase64, outputSchemaSha256, retentionUntil, pinOwner,
                    strategy, sourceCatalogSha256, privateSingletonQualification, false);
        }

        /** Preserves existing ordinary and multi-member definitions without inferring a private singleton. */
        public Definition(Key key, Source source, List<String> columns, String outputSchemaBase64,
                String outputSchemaSha256, Instant retentionUntil, String pinOwner,
                TrainingDatasetReadStrategy strategy, String sourceCatalogSha256) {
            this(key, source, columns, outputSchemaBase64, outputSchemaSha256, retentionUntil, pinOwner,
                    strategy, sourceCatalogSha256, false);
        }

        public Definition {
            Objects.requireNonNull(key);
            Objects.requireNonNull(source);
            columns = List.copyOf(columns);
            requireColumns(columns);
            requireText(outputSchemaBase64, "output schema");
            requireDigest(outputSchemaSha256);
            byte[] schema = java.util.Base64.getDecoder().decode(outputSchemaBase64);
            if (schema.length == 0 || !Sha256Digests.matchesSha256(schema, outputSchemaSha256)) {
                throw new IllegalArgumentException("Training Dataset output schema checksum differs");
            }
            Objects.requireNonNull(retentionUntil);
            requireText(pinOwner, "pin owner");
            Objects.requireNonNull(strategy);
            requireDigest(sourceCatalogSha256);
            if (publicSourceVector && privateSingletonQualification) {
                throw new IllegalArgumentException("Public source vectors cannot be private singleton qualifications");
            }
            if (privateSingletonQualification && (strategy != TrainingDatasetReadStrategy.SNAPSHOT
                    || !"PAIMON".equals(source.format()))) {
                throw new IllegalArgumentException(
                        "Private singleton qualification requires retained Paimon snapshot metadata");
            }
        }

        /** A public snapshot vector always retains its original snapshot proof. */
        public boolean publicSnapshotVector() {
            return publicSourceVector && strategy == TrainingDatasetReadStrategy.SNAPSHOT;
        }

        /** A materialized vector uses the original exact retained export, regardless of its admission mode. */
        public boolean retainedMaterializedVector(int count) {
            return strategy == TrainingDatasetReadStrategy.MATERIALIZED && !privateSingletonQualification
                    && count >= 2 && count <= DatasetSourceHold.MAX_SOURCES;
        }

        public boolean privateMaterializedVector(int count) {
            return retainedMaterializedVector(count) && !publicSourceVector;
        }

        public boolean publicMaterializedVector(int count) {
            return retainedMaterializedVector(count) && publicSourceVector;
        }

        /** A singleton is a qualification only with its immutable positive definition mode. */
        public boolean qualifiesMemberCount(int count) {
            return strategy == TrainingDatasetReadStrategy.SNAPSHOT && !publicSourceVector
                    && (privateSingletonQualification
                    ? count == 1 : count >= 2 && count <= DatasetSourceHold.MAX_SOURCES);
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

    /** Logical reference publication has no object/row counts or artifact realization. */
    record SnapshotPublication(String manifestSha256, String sourceReadIdentity, Instant publishedAt) {
        private static final int MAX_SOURCE_READ_IDENTITY_LENGTH = 2048;

        public SnapshotPublication {
            requireDigest(manifestSha256);
            requireText(sourceReadIdentity, "source read identity");
            if (sourceReadIdentity.length() > MAX_SOURCE_READ_IDENTITY_LENGTH) {
                throw new IllegalArgumentException("Source read identity is oversized");
            }
            Objects.requireNonNull(publishedAt);
        }
    }

    /** Canonical logical reference identity; format-specific physical manifests stay separate. */
    static String snapshotManifestSha256(Definition definition, TrainingDatasetVersion version,
            String principal, String authorizationSha256, String sourceReadIdentity) {
        if (definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT || definition.privateSingletonQualification()
                || !definition.key().equals(new Key(version.id(), version.version()))
                || !version.sourceSnapshots().equals(
                        java.util.Map.of(definition.source().id(), definition.source().snapshot()))) {
            throw new IllegalArgumentException(
                    "Snapshot fingerprint requires its exact scalar logical Dataset definition");
        }
        requireDigest(authorizationSha256);
        requireText(sourceReadIdentity, "source read identity");
        var source = definition.source();
        var key = definition.key();
        var fields = List.of("snapshot-dataset-v1", key.id().tenantId(), key.id().catalogName(),
                key.id().schemaName(), key.id().datasetName(), Long.toString(key.version()), source.id(),
                source.snapshot(), source.format(), source.uuid(), source.location(), source.schemaFingerprint(),
                definition.sourceCatalogSha256(), sourceReadIdentity, definition.outputSchemaSha256(),
                version.definitionSha256(), version.normalizedPlanSha256(), principal, authorizationSha256,
                Long.toString(definition.retentionUntil().toEpochMilli()));
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        for (String field : fields) {
            byte[] bytes = field.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    /**
     * Complete logical version-vector identity for internal multi-member planning. This is deliberately
     * domain-separated from the original scalar publication, and does not assert an atomic cross-table cut.
     */
    static String snapshotCandidateManifestSha256(Definition definition, TrainingDatasetVersion version,
            Intent intent, String authorizationSha256, List<DatasetSourceHold> holds) {
        if (!definition.qualifiesMemberCount(holds.size())) {
            throw new IllegalArgumentException("Private planning requires its immutable qualification cohort");
        }
        return memberManifest(definition, version, intent, authorizationSha256, holds);
    }

    /** Manifest identity for a public reference to a canonical set of independent retained snapshots. */
    static String publishedVectorManifest(Definition definition, TrainingDatasetVersion version, Intent intent,
            String authorizationSha256, List<DatasetSourceHold> holds) {
        if (!definition.publicSnapshotVector() || holds.size() < 2 || holds.size() > DatasetSourceHold.MAX_SOURCES) {
            throw new IllegalArgumentException("Public snapshot manifest requires a complete enrolled vector");
        }
        return memberManifest(definition, version, intent, authorizationSha256, holds);
    }

    private static String memberManifest(Definition definition, TrainingDatasetVersion version,
            Intent intent, String authorizationSha256, List<DatasetSourceHold> holds) {
        if (definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !definition.key().equals(new Key(version.id(), version.version()))
                || !version.ownerPrincipal().equals(intent.principal())
                || !Sha256Digests.matchesSha256(version.normalizedPlan(), version.normalizedPlanSha256())) {
            throw new IllegalArgumentException("Planning identity requires an exact immutable qualified definition");
        }
        requireDigest(authorizationSha256);
        var ordered = DatasetSourceHold.validate(holds, definition, version.sourceSnapshots());
        DatasetSourceHold.requireAuthority(ordered, definition, intent);
        var key = definition.key();
        String domain = definition.publicSnapshotVector() ? "snapshot-dataset-public-vector-v1"
                : definition.privateSingletonQualification()
                ? "snapshot-dataset-private-paimon-singleton-v1" : "snapshot-dataset-member-vector-v1";
        var fields = new java.util.ArrayList<>(List.of(domain,
                key.id().tenantId(), key.id().catalogName(), key.id().schemaName(), key.id().datasetName(),
                Long.toString(key.version()), definition.outputSchemaSha256(), version.definitionSha256(),
                version.normalizedPlanSha256(), intent.principal(), authorizationSha256,
                Long.toString(definition.retentionUntil().toEpochMilli()), Integer.toString(ordered.size())));
        for (var hold : ordered) {
            var source = hold.source();
            fields.addAll(List.of(source.id(), source.snapshot(), source.format(), source.uuid(),
                    source.location(), source.schemaFingerprint(), hold.catalogSha256(),
                    hold.readIdentity(), hold.owner()));
        }
        var digest = Sha256Digests.sha256();
        for (String field : fields) {
            byte[] bytes = field.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    record Version(Definition definition, TrainingDatasetState state, TrainingDatasetPinState pinState,
            Optional<Intent> intent,
                   Optional<Export> export, Optional<Published> published, Optional<SnapshotPublication> snapshot) {
        public Version(Definition definition, TrainingDatasetState state, TrainingDatasetPinState pinState,
                Optional<Intent> intent,
                Optional<Export> export, Optional<Published> published) {
            this(definition, state, pinState, intent, export, published, Optional.empty());
        }
        public Version {
            Objects.requireNonNull(definition);
            Objects.requireNonNull(state);
            Objects.requireNonNull(pinState);
            Objects.requireNonNull(intent);
            Objects.requireNonNull(export);
            Objects.requireNonNull(published);
            Objects.requireNonNull(snapshot);
            boolean reference = definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT;
            if (definition.privateSingletonQualification() && (state == TrainingDatasetState.PUBLISHED
                    || export.isPresent() || published.isPresent() || snapshot.isPresent())) {
                throw new IllegalArgumentException("Private singleton qualification has no public publication");
            }
            if ((reference && (export.isPresent() || published.isPresent())) || (!reference && snapshot.isPresent())) {
                throw new IllegalArgumentException("Dataset publication differs from its read strategy");
            }
            if (state == TrainingDatasetState.PUBLISHED && (pinState != TrainingDatasetPinState.PINNED
                || intent.isEmpty()
                    || (reference ? snapshot.isEmpty() : export.isEmpty() || published.isEmpty()))) {
                throw new IllegalArgumentException("Published Training Dataset authority is incomplete");
            }
        }

        public Optional<String> readManifestSha256() {
            return definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                    ? snapshot.map(SnapshotPublication::manifestSha256) : published.map(Published::manifestSha256);
        }
    }

    record ReadRequest(Key key, String manifestSha256, String principal, String readId,
                       Long start, Long stop, List<String> columns, String workerId,
                       String workerIncarnation, String ownerId, String ownerIncarnation,
                       long ownerFence, Instant expiresAt, TrainingDatasetReadStrategy strategy,
                       Optional<DatasetDerivedMediaAuthority.DerivedMediaReadIdentity> derivedReadBinding) {
        public ReadRequest(Key key, String manifestSha256, String principal, String readId,
                Long start, Long stop, List<String> columns, String workerId, String workerIncarnation,
                String ownerId, String ownerIncarnation, long ownerFence, Instant expiresAt,
                TrainingDatasetReadStrategy strategy) {
            this(key, manifestSha256, principal, readId, start, stop, columns, workerId, workerIncarnation,
                    ownerId, ownerIncarnation, ownerFence, expiresAt, strategy, Optional.empty());
        }

        public ReadRequest(Key key, String manifestSha256, String principal, String readId, long start, long stop,
                List<String> columns, String workerId, String workerIncarnation, String ownerId,
                String ownerIncarnation, long ownerFence, Instant expiresAt) {
            this(key, manifestSha256, principal, readId, start, stop, columns, workerId, workerIncarnation,
                    ownerId, ownerIncarnation, ownerFence, expiresAt, TrainingDatasetReadStrategy.MATERIALIZED);
        }

        public static ReadRequest snapshot(Key key, String manifestSha256, String principal, String readId,
                List<String> columns, String ownerId, String ownerIncarnation, long ownerFence, Instant expiresAt) {
            return new ReadRequest(key, manifestSha256, principal, readId, null, null, columns, null, null,
                    ownerId, ownerIncarnation, ownerFence, expiresAt, TrainingDatasetReadStrategy.SNAPSHOT);
        }
        public ReadRequest withDerivedReadBinding(DatasetDerivedMediaAuthority authority) {
            return new ReadRequest(key, manifestSha256, principal, readId, start, stop, columns, workerId,
                    workerIncarnation, ownerId, ownerIncarnation, ownerFence, expiresAt, strategy,
                    Optional.of(DatasetDerivedMediaAuthority.DerivedMediaReadIdentity.of(authority)));
        }

        public ReadRequest {
            Objects.requireNonNull(key);
            Objects.requireNonNull(derivedReadBinding);
            if (derivedReadBinding.isPresent() && strategy != TrainingDatasetReadStrategy.SNAPSHOT) {
                throw new IllegalArgumentException("Derived read authority requires its original snapshot lease");
            }
            requireDigest(manifestSha256);
            requireText(principal, "read principal");
            requireText(readId, "read id");
            Objects.requireNonNull(strategy);
            if (strategy == TrainingDatasetReadStrategy.MATERIALIZED) {
                requireText(workerId, "worker id");
                requireText(workerIncarnation, "worker incarnation");
                if (start == null || stop == null || start < 0 || stop < start) {
                    throw new IllegalArgumentException("Invalid materialized read bounds");
                }
            } else if (start != null || stop != null || workerId != null || workerIncarnation != null) {
                throw new IllegalArgumentException("Snapshot read cannot claim materialized range or Worker identity");
            }
            requireText(ownerId, "execution owner");
            requireText(ownerIncarnation, "execution owner incarnation");
            if (ownerFence <= 0) {
                throw new IllegalArgumentException("Invalid Training Dataset read bounds");
            }
            columns = List.copyOf(columns);
            requireColumns(columns);
            Objects.requireNonNull(expiresAt);
        }
    }

    record ReadLease(ReadRequest request, String generation, TrainingDatasetReadState state) {
        public ReadLease {
            Objects.requireNonNull(request);
            if (request.strategy() == TrainingDatasetReadStrategy.MATERIALIZED) {
                requireText(generation, "generation");
            } else if (generation != null) {
                throw new IllegalArgumentException("Snapshot read has no artifact generation");
            }
            Objects.requireNonNull(state);
        }
    }

    record SourceHoldStatus(DatasetSourceHold hold, TrainingDatasetPinState state) {
        public SourceHoldStatus {
            Objects.requireNonNull(hold);
            Objects.requireNonNull(state);
        }
    }

    /** Metadata-only planning receipt reconstructed from one locked, complete retained member set. */
    record SnapshotPlanningReceipt(Version version, TrainingDatasetVersion logical,
            List<SourceHoldStatus> members, String manifestSha256) {
        public SnapshotPlanningReceipt {
            Objects.requireNonNull(version);
            Objects.requireNonNull(logical);
            members = List.copyOf(members);
            requireDigest(manifestSha256);
            if (version.state() != TrainingDatasetState.PUBLISHING
                || version.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                    || version.pinState() != TrainingDatasetPinState.PINNED || version.intent().isEmpty()
                    || version.snapshot().isPresent() || !version.definition().qualifiesMemberCount(members.size())
                    || members.stream().anyMatch(member -> member.state() != TrainingDatasetPinState.PINNED)) {
                throw new IllegalStateException("Dataset planning requires every confirmed source hold");
            }
            var holds = members.stream().map(SourceHoldStatus::hold).toList();
            if (!version.definition().key().equals(new Key(logical.id(), logical.version()))
                    || !DatasetSourceHold.validate(holds, version.definition(), logical.sourceSnapshots())
                            .equals(holds)) {
                throw new IllegalStateException("Dataset planning member set is not canonical");
            }
        }
    }

    /**
     * Inspects metadata while the parent lifecycle lock excludes retirement. The callback is synchronous,
     * must validate live connector owners, and must not issue data-read tasks. The receipt is neither a
     * publication nor a durable execution/read lease; it cannot authorize dispatch after this call.
     */
    default <T> T inspectSnapshotPlanning(Key key, Intent intent, Instant now,
            java.util.function.Function<SnapshotPlanningReceipt, T> inspect) {
        throw new UnsupportedOperationException("Dataset multi-source planning unavailable");
    }

    /** Immutable metadata qualification; a singleton is admitted only by the positive locked definition. */
    record SnapshotQualificationReceipt(String manifestSha256, String coverageSha256,
            int memberCount, Instant plannedAt) {
        public SnapshotQualificationReceipt {
            requireDigest(manifestSha256);
            requireDigest(coverageSha256);
            if (memberCount < 1 || memberCount > DatasetSourceHold.MAX_SOURCES) {
                throw new IllegalArgumentException("Invalid qualified Dataset member count");
            }
            Objects.requireNonNull(plannedAt);
        }
    }

    /** Explicit private qualification port. Public admission, discovery and activation are separate. */
    interface SnapshotQualifications {
        /** Runs actual metadata inspection under the original parent lock before recording the vector proof. */
        SnapshotQualificationReceipt recordQualification(Key key, Intent intent, Instant now,
                java.util.function.Function<SnapshotPlanningReceipt, String> inspectCoverage);

        /** Rechecks current exact coverage and the actual query owner; a private lease never activates data. */
        ReadLease prepareQualification(ReadRequest request, Intent intent, Instant now,
                java.util.function.Function<SnapshotPlanningReceipt, String> inspectCoverage);

        Optional<ReadLease> findQualification(String tenantId, String readId);

        /** Closing is only intent. Actual query retirement is still required. */
        boolean closeQualification(ReadRequest request, Instant now);

        /** Whole-query durable retirement only. There is deliberately no private activation API. */
        boolean reconcileQualification(ReadRequest request, Instant now);
    }

    default DatasetPhysicalManifest.Store physicalManifests() {
        throw new UnsupportedOperationException("Physical Dataset manifests are unavailable");
    }

    /** Returns the number of bounded intake-reclamation steps advanced, including partial drains. */
    default int reclaimExpiredPhysicalManifestIntakes(int limit, Instant now) { return 0; }

    /** Returns the number of bounded published-manifest GC steps after reader/source release. */
    default int reclaimRetiredPhysicalManifests(int limit) { return 0; }

    /** Metadata-only qualification port, not an execution/activation lease. An owner may expose it independently. */
    default SnapshotQualificationReceipt recordSnapshotQualification(Key key, Intent intent, Instant now,
            java.util.function.Function<SnapshotPlanningReceipt, String> inspect) {
        return snapshotQualifications().recordQualification(key,intent,now,inspect);
    }

    default SnapshotQualifications snapshotQualifications() {
        throw new UnsupportedOperationException("Dataset snapshot qualification unavailable");
    }

    record ArtifactReclaim(String jobId, String pageId, String objectId, String uri, long sizeBytes,
                           String checksumSha256, String s3VersionId, Optional<ExactObjectRevision> exactRevision) {
        public ArtifactReclaim(String jobId, String pageId, String objectId, String uri, long sizeBytes,
                String checksumSha256, String s3VersionId) {
            this(jobId, pageId, objectId, uri, sizeBytes, checksumSha256, s3VersionId, Optional.empty());
        }

        public ArtifactReclaim {
            requireText(jobId, "job id");
            requireText(pageId, "page id");
            requireText(objectId, "object id");
            requireText(uri, "object uri");
            requireDigest(checksumSha256);
            Objects.requireNonNull(s3VersionId, "legacy version");
            Objects.requireNonNull(exactRevision, "exactRevision");
            boolean oss = exactRevision.filter(value -> value.provider() == StorageType.OSS).isPresent();
            if (sizeBytes <= 0 || (oss ? !uri.startsWith("oss://") || !s3VersionId.isEmpty()
                    : !uri.startsWith("s3://") || s3VersionId.isBlank() || s3VersionId.equals("null"))) {
                throw new IllegalArgumentException("Artifact reclaim requires an exact version receipt");
            }
            exactRevision.ifPresent(revision -> {
                if (revision.sizeBytes() != sizeBytes || (!oss
                        && (revision.provider() != StorageType.S3 || !revision.versionId().equals(s3VersionId)))) {
                    throw new IllegalArgumentException(
                            "Artifact reclaim revision differs from its original write receipt");
                }
            });
        }
    }

    /** Durable acknowledgment of the provider's actual exact-version absence. */
    record ArtifactReclaimCompletion(ArtifactReclaim receipt, ExactObjectReclaimEvidence evidence) {
        public ArtifactReclaimCompletion {
            Objects.requireNonNull(receipt, "receipt");
            Objects.requireNonNull(evidence, "evidence");
            var revision = evidence.revision();
            if (!receipt.checksumSha256().equals(evidence.checksumSha256())
                    || !revision.matchesArtifact(java.net.URI.create(receipt.uri()), receipt.sizeBytes(),
                            receipt.s3VersionId())
                    || (receipt.exactRevision().isPresent()
                            && !receipt.exactRevision().orElseThrow().equals(revision))) {
                throw new IllegalArgumentException("Artifact reclaim observation differs from its original receipt");
            }
        }
    }

    /**
     * Reads a bounded set of original receipts after source and execution drain. A published manifest
     * supplies the full authentication evidence for initial indexing of a historical export.
     */
    List<ArtifactReclaim> artifactReclaimCandidates(Key key, int limit, Instant now,
            Optional<GenerationManifest> publishedManifest);

    /** Reserve the original exact provider revision before any irreversible operation. */
    boolean reserveArtifactReclaim(Key key, ArtifactReclaim receipt, ExactObjectRevision revision, Instant now);

    /** Revalidate a provider operation against the current immutable retirement receipt. */
    boolean artifactReclaimCurrent(Key key, ArtifactReclaim receipt, Instant now);

    /** Records only exact provider-confirmed absence; idempotent after transport uncertainty. */
    boolean recordArtifactReclaimed(Key key, ArtifactReclaimCompletion completion, Instant now);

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

    /** The original event base and Dataset live in the same group. No connector effect is involved. */
    Version confirmHistoryHold(Key key, Intent intent, DatasetSourceHold hold, Instant now);

    /** Recheck a published original history member and the current raw source policy in one view. */
    void requireHistoryHold(Version version, DatasetSourceHold hold, Instant now);

    /** Retire local event holds atomically. Return only pending external member releases. */
    List<SourceReleaseClaim> claimSourceReleases(Key key, Instant now);

    /** Acknowledges only the exact completed connector effect; artifact reclaim remains separate. */
    Version acknowledgeSourceRelease(SourceReleaseClaim claim, Instant now);

    /** Atomically binds the exact PINNED intent, generic export job, graph, and catalog association. */
    Version bindExport(Key key, CatalogExportRequest request, GenerationJob job,
                       GenerationDispatchSpec dispatch, List<GenerationPage> pages,
                       String storageAuthorityBase64, Instant now);

    /** Publishes a retained logical source identity without creating a physical realization. */
    Version markSnapshotPublished(Key key, SnapshotPublication publication, Intent intent, Instant now);

    /** Inspect only the original paged declaration owner's durable admission and proof progress. */
    default DatasetMediaPageDeclaration.Progress mediaDeclarationProgress(Key key, String principal, Instant now) {
        throw new UnsupportedOperationException("Paged media declaration progress is unavailable");
    }

    /** Capture current original authorization revision and subject; reset only metadata checks if changed. */
    default DatasetMediaPageDeclaration.AuthorityCheck beginPagedMediaAuthority(
            Key key, Intent intent, String subjectSha256, Instant now) {
        throw new UnsupportedOperationException("Paged media authority is unavailable");
    }

    /** Fetch one already verified page needing original Stage metadata requalification. */
    default DatasetMediaPageDeclaration.Page pagedMediaAuthorityPage(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, Instant now) {
        throw new UnsupportedOperationException("Paged media authority is unavailable");
    }

    /** Commit the exact next current Stage authorization check after independent authorization. */
    default DatasetMediaPageDeclaration.AuthorityCheck recordPagedMediaAuthority(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, int ordinal, Instant now) {
        throw new UnsupportedOperationException("Paged media authority is unavailable");
    }

    /** Next unverified original declaration; the owner remains PUBLISHING and inaccessible to readers. */
    default Optional<DatasetMediaPageDeclaration.Page> nextPagedMediaProof(Key key, Intent intent, Instant now) {
        throw new UnsupportedOperationException("Paged media proof is unavailable");
    }

    /** Rechecks the original retained source custody for a single page during provider verification. */
    default void requirePagedMediaPublicationCustody(Key key, Intent intent, int ordinal, Instant now) {
        throw new UnsupportedOperationException("Paged media custody is unavailable");
    }

    /** Commit only one exact independently verified page behind its original publication owner. */
    default void recordPagedMediaProof(Key key, Intent intent, int ordinal,
            DatasetExternalMediaManifest proof, Instant now) {
        throw new UnsupportedOperationException("Paged media proof is unavailable");
    }

    /** One already proved original media/assignment page awaiting actual retained-slice verification. */
    default Optional<DatasetPagedMediaQualityDeclaration.ProofPage> nextPagedQualityProof(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck currentAuthority, Instant now) {
        throw new UnsupportedOperationException("Paged quality verification is unavailable");
    }

    /** Persist exact independently observed slice digests under the original current Dataset owner. */
    default int recordPagedQualityProof(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck currentAuthority,
            int ordinal, Map<String, String> verifiedSlices, Instant now) {
        throw new UnsupportedOperationException("Paged quality verification is unavailable");
    }

    /** Current read-only qualification of the original published media root. */
    default DatasetMediaPageDeclaration.AuthorityCheck beginPublishedQualityAuthority(
            Key key, String root, String principal, String subject, Instant now) {
        throw new UnsupportedOperationException("Published paged quality authorization is unavailable");
    }

    default DatasetMediaPageDeclaration.AuthorityCheck recordPublishedQualityAuthority(Key key, String root,
            String principal, DatasetMediaPageDeclaration.AuthorityCheck expected, int ordinal, Instant now) {
        throw new UnsupportedOperationException("Published paged quality authorization is unavailable");
    }

    /** Advances at most 128 immutable retained slices in the original global quality scan. */
    default boolean advancePagedQualityScan(Key key, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck currentAuthority, Instant now) {
        throw new UnsupportedOperationException("Paged quality scan is unavailable");
    }

    /** Atomically makes the complete original proof tree visible under the original snapshot owner. */
    default Version markPagedSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck expected, Instant now) {
        throw new UnsupportedOperationException("Paged media publication is unavailable");
    }

    /** Same original paged publication, with the independently complete derived source authority. */
    default Version markPagedDerivedSnapshotPublished(Key key, SnapshotPublication publication, Intent intent,
            DatasetMediaPageDeclaration.AuthorityCheck outputAuthority, DatasetDerivedMediaAuthority sourceAuthority,
            Instant now) {
        throw new UnsupportedOperationException("Paged derived media publication is unavailable");
    }

    /** Read one original declaration page, not an access grant. */
    default Optional<DatasetMediaPageDeclaration.Page> externalMediaDeclarationPage(Key key, int ordinal) {
        throw new UnsupportedOperationException("Paged media declaration read is unavailable");
    }

    /** Resolve one exact immutable member to its original page without reconstructing the roster. */
    default Optional<Integer> externalMediaDeclarationOrdinal(Key key, String memberId) {
        throw new UnsupportedOperationException("Paged media declaration lookup is unavailable");
    }

    /** Persist one exact, bounded declaration page of the original Dataset version. */
    default void appendMediaDeclarationPage(Key key, String definitionSha256, String principal,
            DatasetMediaPageDeclaration.Page page, Instant now) {
        throw new UnsupportedOperationException("Paged media declaration intake is unavailable");
    }

    /** Begin or resume the current authorization witness of an exact persisted derivation recipe. */
    default DatasetDerivedMediaAuthority beginDerivedMediaAuthority(
            Key key, Intent intent, String subjectSha256, Instant now) {
        throw new UnsupportedOperationException("Derived media authority is unavailable");
    }

    /** Commit the next independently authorized original input or predecessor page under its existing owner. */
    default DatasetDerivedMediaAuthority recordDerivedMediaAuthority(Key key, Intent intent,
            DatasetDerivedMediaAuthority expected, DatasetDerivedMediaAuthority.Cursor cursor, Instant now) {
        throw new UnsupportedOperationException("Derived media authority is unavailable");
    }

    /** Recheck the original published recipe without mistaking a historical Stage check for current authority. */
    default void requirePublishedDerivedMediaAuthority(Key key, String subjectSha256, Instant now) {
        throw new UnsupportedOperationException("Derived media authority is unavailable");
    }

    /** Only the original public Dataset query may attest an exact declared ancestor. Never a physical source grant. */
    default boolean qualifiesOriginalOrdinaryAncestor(Key ancestor, String manifest, String execution,
            org.pangrova.security.api.identity.UserIdentity subject, Instant now) { return false; }

    /** Recover the original published witness before opening the same ordinary Dataset's read lease.
     * This consults current authority and never grants a source scan or an endpoint. */
    default Optional<DatasetDerivedMediaAuthority> originalSnapshotAncestry(Key key,
            org.pangrova.security.api.identity.UserIdentity subject, String manifestSha256, Instant now) {
        throw new UnsupportedOperationException("Ordinary Dataset read enrollment is unavailable");
    }

    /** Recheck the exact complete ancestry of the original authenticated reader. */
    default void requireCurrentPublishedDerivedMediaAuthority(Key key,
            org.pangrova.security.api.identity.UserIdentity subject, DatasetDerivedMediaAuthority expected,
            Instant now) {
        throw new UnsupportedOperationException("Derived media authority is unavailable");
    }

    /**
     * Captures the current authorization revision before any inline Stage checks or physical proofs.
     * The returned action holds no transaction or lock while the Coordinator performs external I/O.
     */
    InlineMediaPublication beginInlineMediaPublication(Key key, SnapshotPublication publication, Intent intent);

    /** Publishes the exact retained snapshot only if its original authorization revision still holds. */
    @FunctionalInterface
    interface InlineMediaPublication {
        Version publish(DatasetExternalMediaManifest manifest, Optional<DatasetExternalMediaQualityDecision> quality,
                Optional<DatasetDerivedMediaAuthority> derivedAuthority, Instant now);
    }

    /** Records one idempotent human review against the original retained media release. */
    DatasetExternalMediaAnnotation.Event appendExternalMediaAnnotation(Key key,
            DatasetExternalMediaAnnotation.Command command, String actor, Instant now);

    /** Verifies that an exact retained release still has every required review across its data ancestry. */
    boolean externalMediaApprovalChainAvailable(Key key, String manifestSha256, Instant now);

    /** Checks the original accepted Stage copies and active retained source before provider I/O. */
    void requireManagedExternalMediaPublication(Key key, Intent intent, String definitionSha256, Instant now);

    /** Revalidates the selected managed copy against the original retained snapshot owner's current hold. */
    void requireExternalMediaCustody(Key key, String manifestSha256, String mediaRootSha256,
            Set<String> selectedMembers, Instant now);

    /** Retrieves metadata-only passing evidence from the original immutable proof root. */
    Optional<DatasetExternalMediaQualityDecision> externalMediaQuality(Key key);

    /** Reopens the immutable metadata root; it does not grant access to bytes. */
    Optional<DatasetExternalMediaManifest> externalMedia(Key key);

    /** Bounded ordinal lookup against one already committed proof root; it is not a read grant. */
    Optional<DatasetExternalMediaManifest.Page> externalMediaPage(Key key, int ordinal);


    /**
     * Publishes the exact generic manifest and verifies its scoped output receipts while
     * building the immutable range index under the lifecycle and publication locks.
     * The validator must be pure (no external calls); already indexed identical
     * publications do not re-enumerate the receipt cohort.
     */
    Version markPublished(Key key, GenerationManifest manifest, Intent intent,
                          java.util.function.Consumer<GenerationOutput> requireOutput, Instant now);

    /** Metadata of a published empty result. It is not a read lease or an object credential. */
    record PublishedArrowSchema(String format, String ipcBase64, String ipcSha256, String logicalSchemaSha256) {
        public PublishedArrowSchema {
            if (!"ARROW_IPC_SCHEMA_STREAM_V1".equals(format) || ipcBase64 == null || ipcBase64.isEmpty()
                    || ipcBase64.length() > 4 * ((1024 * 1024 + 2) / 3)) {
                throw new IllegalArgumentException("Invalid bounded Arrow schema stream metadata");
            }
            requireDigest(ipcSha256);
            requireDigest(logicalSchemaSha256);
        }
    }

    /** Restores only original schema metadata under the exact active publication and current authorization. */
    PublishedArrowSchema emptyResultSchema(Key key, GenerationManifest manifest, Intent intent, Instant now);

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

    /**
     * Internal pre-admission qualification of the ordinary paged derived snapshot's original
     * data ancestry, bound to the actual admitted reader and execution owner. This creates
     * no read lease and grants no data access. Public admission remains separately required.
     */
    default void requireDerivedSnapshotAncestryQualification(ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity authenticatedSubject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        throw new UnsupportedOperationException("Derived snapshot ancestry qualification is unavailable");
    }

    /** Prepare the original read under the exact authenticated current ancestry witness, not a caller token. */
    default ReadLease prepareDerivedSnapshotRead(ReadRequest request, Intent intent,
            org.pangrova.security.api.identity.UserIdentity authenticatedSubject,
            DatasetDerivedMediaAuthority expected, Instant now) {
        throw new UnsupportedOperationException("Derived snapshot read admission is unavailable");
    }

    /** Internal data qualification of an already-published, retained materialized source vector. */
    default ReadLease prepareMaterializedQualificationRead(ReadRequest request, Intent intent, Instant now) {
        throw new UnsupportedOperationException("Materialized qualification is not supported by this store");
    }

    Optional<ReadLease> findRead(String tenantId, String readId);

    /** Internal bounded lookup of admitted data read leases; no new read or drain authority. */
    int MAX_READ_LOOKUPS = 256;

    record ReadIdentity(String tenantId, String readId) {
        public ReadIdentity {
            requireText(tenantId, "read tenant");
            requireText(readId, "read identity");
        }

        public static ReadIdentity of(ReadRequest request) {
            return new ReadIdentity(request.key().id().tenantId(), request.readId());
        }
    }

    /** Returns only existing data-read rows for this exact bounded set of tenant/read keys. */
    Map<ReadIdentity, ReadLease> findReads(List<ReadIdentity> identities);

    /** Reconciles exact ordinary query retirement; absence only counts after a fenced durable read admission. */
    boolean reconcileSnapshotRead(ReadRequest request, Instant now);

    /**
     * Bounded recovery of durable public snapshot receipts after ordinary-query retirement.
     * Returns the number of reconciled candidates, including a concurrent identical drain.
     * Never reconciles materialized or private qualification reads and never releases a source pin.
     */
    int reconcileRetiredSnapshotReads(int limit, Instant now);

    /**
     * Bounded durable expiry sweep for admitted data readers. Returns newly persisted
     * CLOSING intents; neither expiry nor cancellation can establish physical drain.
     */
    List<ReadIdentity> requestExpiredDataReads(int limit, Instant now);

    /** Keyset over one finite sweep of durable close intents (not Worker drain receipts). */
    record ClosingReadCursor(ReadIdentity after, ReadIdentity through) {
        public ClosingReadCursor {
            Objects.requireNonNull(after);
            Objects.requireNonNull(through);
            if (compare(after, through) >= 0) {
                throw new IllegalArgumentException("Invalid closing Dataset read cursor");
            }
        }

        private static int compare(ReadIdentity left, ReadIdentity right) {
            int byTenant = org.pangrova.common.text.Utf8Order.compareUnsigned(left.tenantId(), right.tenantId());
            return byTenant == 0
                    ? org.pangrova.common.text.Utf8Order.compareUnsigned(left.readId(), right.readId())
                    : byTenant;
        }
    }

    record ClosingReadPage(List<ReadIdentity> identities, Optional<ClosingReadCursor> next) {
        public ClosingReadPage {
            identities = List.copyOf(identities);
            Objects.requireNonNull(next);
            if (identities.size() > MAX_READ_LOOKUPS || next.isPresent() && (identities.isEmpty()
                    || !next.orElseThrow().after().equals(identities.get(identities.size() - 1)))) {
                throw new IllegalArgumentException("Invalid closing Dataset read page");
            }
            for (int i = 1; i < identities.size(); i++) {
                if (ClosingReadCursor.compare(identities.get(i - 1), identities.get(i)) >= 0) {
                    throw new IllegalArgumentException("Unordered closing Dataset read page");
                }
            }
        }
    }

    /**
     * Reopen bounded durable CLOSING intents, including one whose cancel request lost acknowledgement.
     * No state transition, read permission, cancellation acknowledgement or drain authority is returned.
     */
    ClosingReadPage closingDataReads(Optional<ClosingReadCursor> after, int limit);

    /** Internal recovered-drain lookup of the server-generated globally unique execution ID. */
    Optional<ReadLease> findReadByExecution(String readId);

    /** Rechecks the existing admitted snapshot lease and original execution owner without activating it. */
    default ReadLease requireCurrentSnapshotRead(ReadRequest request, Instant now) {
        throw new UnsupportedOperationException("Original current snapshot read proof is unavailable");
    }

    /**
     * Rechecks current authority for an exact active public lease. A returned lease records
     * durable close intent, never proof of drain. Absence grants no read or renewal authority.
     */
    Optional<ReadLease> requestCloseIfAuthorizationRevoked(ReadRequest request, Instant now);

    /** Makes a prepared worker response visible only while its read is still open. */
    boolean activateRead(ReadRequest request, Instant now);

    /** Idempotent client request. Never implies physical drain. */
    Optional<ReadLease> requestClose(String tenantId, String readId, String principal, Instant now);

    /**
     * Accepts exact authenticated Worker drain or local proven no-send retirement only.
     * False means no lease exists after the same version-row serialization as prepare;
     * a mismatched existing lease is rejected, never treated as absence.
     */
    boolean recordDrained(ReadRequest request, byte[] drainEvidence, Instant now);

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
