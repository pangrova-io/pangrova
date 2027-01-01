package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.protobuf.ByteString;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetDerivedMediaAuthority;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Export;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Published;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceReleaseClaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.metastore.client.TrainingDatasetClient.Control;
import org.pangrova.metastore.client.TrainingDatasetClient.Lease;
import org.pangrova.metastore.client.TrainingDatasetClient.MediaSource;
import org.pangrova.metastore.client.TrainingDatasetClient.MediaStage;
import org.pangrova.metastore.client.TrainingDatasetClient.Row;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** One mutable edit of a single version. The Meta row owns the independently validated lease envelopes. */
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
final class DatasetLedger {
    // Null in historical rows; set only after an observed retired original export owner.
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public Boolean exportReleaseClaimed;
    enum Phase { ACQUIRING, SNAPSHOT, EXPORTING, MATERIALIZED, FAILED, RELEASING, RETIRED }

    Phase phase = Phase.ACQUIRING;
    Export export;
    Published published;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    PublicationCheck publicationCheck;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    String publicationIdentity;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt privatePaimonQualification;


    /** CAS claim over read-only output verification for one exact original. Never a publication. */
    record PublicationCheck(String manifest, String coordinator, String incarnation, long enrollment,
            java.util.UUID nonce, Instant until) {
        PublicationCheck {
            if (!Sha256Digests.isSha256Hex(manifest) || coordinator.isBlank() || incarnation.isBlank() || enrollment < 1
                    || nonce == null || until == null) throw new IllegalArgumentException("Invalid Dataset output verification claim");
        }
    }

    SnapshotPublication snapshot;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    MetaDatasetPhysicalReceipt physical;
    Instant publicationAfter;
    Instant retentionAfter;
    DatasetExternalMediaManifest media;
    DatasetMediaPages paged = new DatasetMediaPages();
    DatasetExternalMediaQualityDecision quality;
    DatasetDerivedMediaAuthority derived;
    List<String> pages = List.of();
    List<DatasetExternalMediaAnnotation.Event> annotations = new ArrayList<>();
    Map<String, Winner> winners = new LinkedHashMap<>();
    Map<String, SourceReleaseClaim> claims = new LinkedHashMap<>();
    Map<Integer, String> reserved = new LinkedHashMap<>();
    Set<String> released = new LinkedHashSet<>();
    Map<Integer, String> reclaimed = new LinkedHashMap<>();

    @JsonIgnore
    final Map<String, Admission> reads = new TreeMap<>(Utf8Order::compareUnsigned);

    record Winner(String digest, long fence, long epoch,
            org.pangrova.generation.api.execution.GenerationExecutionOwner owner, int attempt) {
        static Winner of(org.pangrova.protocol.rest.task.TaskReportEvidence evidence) {
            var bytes = evidence.bytes().toByteArray();
            var identity = evidence.report().getAttempt();
            var selected = identity.getExecutionOwner();
            return new Winner(Sha256Digests.sha256Hex(bytes),
                    identity.getFencingToken(), identity.getControlEpoch(),
                    new org.pangrova.generation.api.execution.GenerationExecutionOwner(selected.getOwnerId(),
                            selected.getOwnerIncarnation(), selected.getFencingToken()), identity.getAttemptId());
        }

        static Winner from(org.pangrova.generation.api.page.GenerationPageCompletion accepted) {
            try {
                var original = org.pangrova.protocol.rest.task.TaskReportEvidence.decode(
                        ByteString.copyFrom(accepted.reportBytes()));
                var result = of(original);
                if (result.fence != accepted.fencingToken() || result.epoch != accepted.ownerEpoch()
                        || !result.owner.equals(accepted.executionOwner())
                        || !result.digest.equals(accepted.reportSha256())) {
                    throw new SecurityException("Training Dataset page belongs to another winner");
                }
                return result;
            } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
                throw new IllegalArgumentException("Malformed Training Dataset report", invalid);
            }
        }

        org.pangrova.generation.codec.format.GenerationArtifactReportEvidence.VerifiedReport verify(
                Definition definition, Export export, org.pangrova.generation.api.page.GenerationPage page,
                org.pangrova.generation.api.page.GenerationPageCompletion accepted) {
            var job = new org.pangrova.generation.api.identity.GenerationJobKey(definition.key().id().tenantId(),
                    export.jobId());
            var identity = new org.pangrova.generation.codec.format.GenerationArtifactReportEvidence.Identity(
                    job.executionId(), page.pageId(), export.generation(), definition.source().id(),
                    definition.source().snapshot(), fence, epoch, owner);
            var decoder = java.util.Base64.getDecoder();
            var result = org.pangrova.generation.codec.format.GenerationArtifactReportEvidence.verifyOrderedReport(
                    accepted.reportBytes(), digest, identity, decoder.decode(export.storageAuthorityBase64()));
            result.requireOutputProjection(accepted.outputs());
            result.requirePageCoordinates(page.stageId(), page.partitionId(), attempt);
            return result;
        }
    }

    record Admission(Key key, String manifest, String principal, String readId, Long start, Long stop,
            List<String> columns, String workerId, String workerIncarnation, String ownerId, String ownerIncarnation,
            long fence, Instant expires, TrainingDatasetReadStrategy strategy,
            DatasetDerivedMediaAuthority.DerivedMediaReadIdentity derived, String generation, TrainingDatasetReadState state,
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            String purpose) {
        static final String PRIVATE = "MATERIALIZED_QUALIFICATION";
        Admission {
            if (purpose != null && !PRIVATE.equals(purpose)) throw new IllegalArgumentException("Unknown Dataset read purpose");
        }
        static Admission from(ReadLease lease) { return from(lease, null); }
        static Admission from(ReadLease lease, String purpose) {
            var r = lease.request();
            return new Admission(r.key(), r.manifestSha256(), r.principal(), r.readId(), r.start(), r.stop(),
                    r.columns(), r.workerId(), r.workerIncarnation(), r.ownerId(), r.ownerIncarnation(),
                    r.ownerFence(), r.expiresAt(), r.strategy(), r.derivedReadBinding().orElse(null),
                    lease.generation(), lease.state(), purpose);
        }

        ReadLease lease() {
            return new ReadLease(new ReadRequest(key, manifest, principal, readId, start, stop, columns,
                    workerId, workerIncarnation, ownerId, ownerIncarnation, fence, expires, strategy,
                    Optional.ofNullable(derived)), generation, state);
        }

        Lease envelope() {
            var original = from(new ReadLease(lease().request(), generation, TrainingDatasetReadState.PREPARING), purpose);
            var request = MetaTrainingDatasets.Document.bytes(original);
            var identity = ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray()));
            return new Lease(readId, principal, ownerId, ownerIncarnation, Objects.toString(workerId, ""),
                    Objects.toString(workerIncarnation, ""), fence, expires, switch (state) {
                        case PREPARING -> 0;
                        case ACTIVE -> 1;
                        case CLOSING -> 2;
                        case DRAINED -> 3;
                    }, identity, request);
        }
    }

    // The same immutable object may appear under different profiles and lengths.
    // Only provider, routing scope, canonical key and version identify physical custody.
    private static ByteString physical(ExactObjectRevision revision) {
        return MetaObjectCustody.physical(revision);
    }

    static String reservation(ExactObjectRevision revision) {
        return java.util.Base64.getEncoder().encodeToString(physical(revision).toByteArray());
    }

    private static void addStage(Map<String, MediaStage> stages, MediaStage item) {
        var old = stages.putIfAbsent(item.id().toString(), item);
        if (old != null && !old.equals(item)) {
            throw new IllegalArgumentException("Conflicting Stage revisions within one Dataset");
        }
    }

    private Control control(Row row, ByteString records) {
        var stages = new TreeMap<String, MediaStage>();
        var pins = new java.util.TreeSet<>(ByteString.unsignedLexicographicalComparator());
        if (media != null) {
            for (var m : media.members()) {
                pins.add(physical(m.object()));
                addStage(stages, new MediaStage(m.stageId(), m.stageRevision(), m.profileIncarnation(), m.profileRevision()));
            }
        }
        var reservations = reserved.values().stream()
                .map(encoded -> ByteString.copyFrom(java.util.Base64.getDecoder().decode(encoded)))
                .sorted(ByteString.unsignedLexicographicalComparator()).toList();
        var membership = new ArrayList<MediaSource>();
        for (var page : paged.declarations) {
            var declared = page.declaration();
            for (var m : declared.members()) {
                pins.add(physical(m.object()));
                addStage(stages, new MediaStage(m.stageId(), m.stageRevision(), m.profileIncarnation(), m.profileRevision()));
            }
            var sources = declared.sourceAssociations();
            if (!sources.isEmpty()) {
                declared.members().forEach(m -> membership.add(new MediaSource(m.memberId(), sources.get(m.memberId()))));
            }
        }
        return new Control(phase.ordinal(), export == null ? "" : export.jobId(), records,
                reads.values().stream().map(Admission::envelope).toList(), membership,
                phase == Phase.RETIRED ? List.of() : List.copyOf(stages.values()),
                phase == Phase.RETIRED ? List.of() : List.copyOf(pins), reservations,
                DatasetMediaLineage.release(row, this),Boolean.TRUE.equals(exportReleaseClaimed));
    }

    /** A recovered acknowledgement names an original member, never a position or a count. */
    private void requireReleaseRoster(Row row) {
        if (claims.isEmpty()) {
            if (!released.isEmpty() || phase == Phase.RETIRED && !row.intent().isEmpty()) {
                throw new IllegalStateException("Dataset release is missing its original claims");
            }
            return;
        }
        if ((phase != Phase.RELEASING && phase != Phase.RETIRED) || row.intent().isEmpty()
                || claims.size() != row.holds().size() || !claims.keySet().containsAll(released)
                || phase == Phase.RETIRED && !released.equals(claims.keySet())) {
            throw new IllegalStateException("Incomplete or foreign Dataset release roster");
        }
        var document = MetaTrainingDatasets.Document.decode(row);
        var identities = new java.util.HashSet<java.util.UUID>();
        for (int ordinal = 0; ordinal < document.holds().size(); ordinal++) {
            var member = document.holds().get(ordinal);
            var claim = claims.get(member.owner());
            var action = switch (row.holds().get(ordinal).phase()) {
                case PINNED -> TrainingDatasetReleaseAction.UNPIN_CONFIRMED;
                case INTENDED, ENTERED -> TrainingDatasetReleaseAction.REVOKE_UNCERTAIN;
                case ABSENT -> throw new IllegalStateException("Attempt to release an absent Dataset source");
            };
            if (claim == null || !member.equals(claim.hold()) || !claim.key().equals(document.definition().key())
                    || claim.action() != action || claim.claimedAt().isBefore(row.expires())
                    || !identities.add(claim.claimId())) {
                throw new IllegalStateException("Dataset release differs from its exact original member");
            }
        }
    }

    Control encode(Row row) {
        requireReleaseRoster(row);
        return control(row, MetaTrainingDatasets.Document.bytes(this));
    }

    static DatasetLedger decode(Row row) {
        var control = row.control();
        var ledger = control.records().isEmpty() ? new DatasetLedger()
                : CanonicalJsonMapper.readValueUnchecked(control.records().toStringUtf8(), DatasetLedger.class);
        for (var read : control.reads()) {
            var original = CanonicalJsonMapper.readValueUnchecked(read.request().toStringUtf8(), Admission.class);
            var state = switch (read.status()) {
                case 0 -> TrainingDatasetReadState.PREPARING;
                case 1 -> TrainingDatasetReadState.ACTIVE;
                case 2 -> TrainingDatasetReadState.CLOSING;
                case 3 -> TrainingDatasetReadState.DRAINED;
                default -> throw new IllegalArgumentException("Invalid Training Dataset read state");
            };
            ledger.reads.put(read.id(), Admission.from(new ReadLease(original.lease().request(), original.generation(), state), original.purpose()));
        }
        ledger.requireReleaseRoster(row);
        if (!ledger.reserved.keySet().containsAll(ledger.reclaimed.keySet())
                || ledger.reserved.keySet().stream().anyMatch(slot -> slot < 0)
                || !control.equals(ledger.control(row, control.records()))) {
            throw new IllegalArgumentException("Training Dataset control and lease identities disagree");
        }
        return ledger;
    }

    TrainingDatasetPinState state(DatasetSourceHold hold, TrainingDatasetPinState initial) {
        if (released.contains(hold.owner())) return TrainingDatasetPinState.RELEASED;
        if (claims.containsKey(hold.owner())) return TrainingDatasetPinState.RELEASING;
        return initial;
    }

    Version version(Definition definition, Intent intent, TrainingDatasetPinState pin) {
        var state = switch (phase) {
            case ACQUIRING -> intent == null ? TrainingDatasetState.DEFINED : TrainingDatasetState.PUBLISHING;
            case EXPORTING -> TrainingDatasetState.PUBLISHING;
            case SNAPSHOT, MATERIALIZED -> TrainingDatasetState.PUBLISHED;
            case FAILED -> TrainingDatasetState.FAILED;
            case RELEASING -> TrainingDatasetState.RETIRING;
            case RETIRED -> TrainingDatasetState.RETIRED;
        };
        if (!claims.isEmpty()) {
            pin = released.containsAll(claims.keySet())
                    ? TrainingDatasetPinState.RELEASED : TrainingDatasetPinState.RELEASING;
        }
        return new Version(definition, state, pin, Optional.ofNullable(intent), Optional.ofNullable(export),
                Optional.ofNullable(published), Optional.ofNullable(snapshot));
    }
}
