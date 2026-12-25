package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CoordinatorActor;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.FileSpaceAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfileAction;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.FileRegistryCut;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpace;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpaceById;
import org.pangrova.protocol.meta.v1.FileRegistryFileSpaceByName;
import org.pangrova.protocol.meta.v1.FileRegistryListFileSpaces;
import org.pangrova.protocol.meta.v1.FileRegistryListStorageProfiles;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfile;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfileCurrent;
import org.pangrova.protocol.meta.v1.FileRegistryStorageProfileRevision;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadFileRegistryResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceFileSpaceOperationIntent;
import org.pangrova.protocol.meta.v1.SourceStorageProfileOperationIntent;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/**
 * One authenticated Coordinator channel for authoritative FILE/Stage namespace
 * and immutable storage-profile state. Nothing here signs a Worker grant or
 * touches object bytes.
 */
@Internal
public final class FileRegistryAuthorityClient {
    private static final ByteString SOURCE_SCOPE =
            ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final int MAX_REQUEST = 64 * 1024;
    private static final int MAX_RESPONSE = 4 * 1024 * 1024 + 64 * 1024;
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse>
            MUTATE = MetaWireCodec.strict(SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                    SourceAuthorityMutationResponse.parser(), MAX_RESPONSE);
    private static final MethodDescriptor<ReadFileRegistryRequest, ReadFileRegistryResponse>
            READ = MetaWireCodec.strict(SourceAuthorityServiceGrpc.getReadFileRegistryMethod(),
                    ReadFileRegistryResponse.parser(), MAX_RESPONSE);

    private final Channel channel;
    private final ReadRoute route;

    FileRegistryAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Wrong source scope");
        }
    }

    public record FileSpaceSnapshot(UUID id, SpaceType spaceType, String catalog, String schema,
            String name, boolean external, String storageProfile, String location,
            String managedRoot, boolean directoryEnabled, String comment, String owner,
            Instant createdAt, Instant updatedAt) {
        public FileSpaceSnapshot {
            Objects.requireNonNull(id);
            Objects.requireNonNull(spaceType);
            for (String value : List.of(catalog, schema, name, storageProfile, location,
                    managedRoot, comment, owner)) {
                Objects.requireNonNull(value);
            }
            Objects.requireNonNull(createdAt);
            Objects.requireNonNull(updatedAt);
        }
    }

    public record StorageProfileSnapshot(String name, StorageType storageType, String bucket,
            String prefix, String endpoint, String region, Map<String, String> options,
            UUID incarnationId, long revision) {
        public StorageProfileSnapshot {
            Objects.requireNonNull(name);
            Objects.requireNonNull(storageType);
            options = Map.copyOf(Objects.requireNonNull(options));
            Objects.requireNonNull(incarnationId);
            if (revision <= 0 || incarnationId.equals(new UUID(0, 0))) throw invalid("Profile revision identity");
        }
    }

    public sealed interface ReadResult<T> permits Found, Missing, Rejected {}

    public record Found<T>(T value) implements ReadResult<T> {
        public Found { Objects.requireNonNull(value); }
    }

    public record Missing<T>() implements ReadResult<T> {}

    public record Rejected<T>(SourceAuthorityUnavailable.Reason reason) implements ReadResult<T> {
        public Rejected { Objects.requireNonNull(reason); }
    }

    public sealed interface MutationOutcome<T> permits Applied, Refused {}

    public record Applied<T>(T value, boolean changed) implements MutationOutcome<T> {}

    public record Refused<T>(SourceAuthorityUnavailable.Reason reason) implements MutationOutcome<T> {
        public Refused { Objects.requireNonNull(reason); }
    }

    /** Apply one original Volume/Stage action with exact operation identity and receipt checks. */
    public MutationOutcome<FileSpaceSnapshot> mutateFileSpace(CoordinatorActor actor,
            FileSpaceAction action, ByteString operationId, Instant deadline, MetaCallDeadline workflow) {
        var encoded = SourceFileRegistryIntentCodec.fileSpace(actor, action, operationId, deadline);
        var request = SourceAuthorityMutationRequest.newBuilder()
                .setRoute(route).setOperationId(encoded.operationId())
                .setIntentSha256(encoded.intentSha256())
                .setAbsoluteDeadline(instant(encoded.originalDeadline()))
                .setFileSpace(SourceFileSpaceOperationIntent.newBuilder()
                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                .build();
        var phase = new Phase(operationId, deadline, workflow);
        var result = unary(MUTATE, request, workflow);
        return switch (result.getResultCase()) {
            case RECEIPT -> {
                var receipt = requireReceipt(request, result.getReceipt(), phase);
                if (!receipt.hasFileSpace()) throw invalid("Wrong original file space outcome");
                var outcome = receipt.getFileSpace();
                if (outcome.getAction() != action.tag() || outcome.getAction() == 0) {
                    throw invalid("Wrong original file space outcome");
                }
                if (outcome.getAction() == 4) {
                    if (outcome.hasSpace() != outcome.getChanged()) {
                        throw invalid("Dropped file space outcome shape");
                    }
                } else if (!outcome.hasSpace()
                        || outcome.getAction() != 1 && !outcome.getChanged()) {
                    throw invalid("File space mutation outcome shape");
                }
                FileSpaceSnapshot value = outcome.hasSpace() ? space(outcome.getSpace()) : null;
                yield new Applied<>(value, outcome.getChanged());
            }
            case UNAVAILABLE -> new Refused<>(reason(result.getUnavailable()));
            default -> throw invalid("Absent original file space result");
        };
    }

    /** Apply one original immutable storage-profile action with receipt checks. */
    public MutationOutcome<StorageProfileSnapshot> mutateStorageProfile(CoordinatorActor actor,
            StorageProfileAction action, ByteString operationId, Instant deadline, MetaCallDeadline workflow) {
        var encoded = SourceFileRegistryIntentCodec.storageProfile(actor, action, operationId, deadline);
        var request = SourceAuthorityMutationRequest.newBuilder()
                .setRoute(route).setOperationId(encoded.operationId())
                .setIntentSha256(encoded.intentSha256())
                .setAbsoluteDeadline(instant(encoded.originalDeadline()))
                .setStorageProfile(SourceStorageProfileOperationIntent.newBuilder()
                        .setCanonicalOriginalBody(encoded.canonicalOriginalBody()))
                .build();
        var phase = new Phase(operationId, deadline, workflow);
        var result = unary(MUTATE, request, workflow);
        return switch (result.getResultCase()) {
            case RECEIPT -> {
                var receipt = requireReceipt(request, result.getReceipt(), phase);
                if (!receipt.hasStorageProfile()) throw invalid("Wrong original storage profile outcome");
                var outcome = receipt.getStorageProfile();
                if (outcome.getAction() != action.tag() || outcome.getAction() == 0
                        || outcome.getAction() == 2 && outcome.hasProfile() != outcome.getChanged()
                        || outcome.getAction() == 1 && !outcome.hasProfile()) {
                    throw invalid("Wrong original storage profile outcome shape");
                }
                StorageProfileSnapshot value = outcome.hasProfile() ? profile(outcome.getProfile()) : null;
                yield new Applied<>(value, outcome.getChanged());
            }
            case UNAVAILABLE -> new Refused<>(reason(result.getUnavailable()));
            default -> throw invalid("Absent original storage profile result");
        };
    }

    /** Read one file space by stable UUID through a bounded pinned Meta view. */
    public ReadResult<FileSpaceSnapshot> findFileSpaceById(UUID id, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(id);
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setFileSpaceById(FileRegistryFileSpaceById.newBuilder()
                        .setFileSpaceId(ByteString.copyFrom(uuidBytes(id))))
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case FILE_SPACE -> {
                var observation = response.getFileSpace();
                requireCut(observation.getCut(), deadline);
                yield new Found<>(space(observation.getSpace()));
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original file space lookup result");
        };
    }

    /** Read one file space by exact type/catalog/schema/name identity. */
    public ReadResult<FileSpaceSnapshot> findFileSpaceByName(SpaceType type, String catalog,
            String schema, String name, Instant deadline, MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setFileSpaceByName(FileRegistryFileSpaceByName.newBuilder()
                        .setSpaceType(type.tag()).setCatalog(catalog).setSchema(schema).setName(name))
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case FILE_SPACE -> {
                var observation = response.getFileSpace();
                requireCut(observation.getCut(), deadline);
                yield new Found<>(space(observation.getSpace()));
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original file space lookup result");
        };
    }

    /** List one file-space type within optional catalog/schema filters. */
    public ReadResult<List<FileSpaceSnapshot>> listFileSpaces(SpaceType type, String catalog,
            String schema, Instant deadline, MetaCallDeadline workflow) {
        var builder = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setListFileSpaces(FileRegistryListFileSpaces.newBuilder().setSpaceType(type.tag()));
        if (catalog != null) builder.getListFileSpacesBuilder().setCatalog(catalog);
        if (schema != null) builder.getListFileSpacesBuilder().setSchema(schema);
        var response = read(builder.build(), deadline, workflow);
        return switch (response.getResultCase()) {
            case FILE_SPACES -> {
                var observation = response.getFileSpaces();
                requireCut(observation.getCut(), deadline);
                List<FileSpaceSnapshot> values = new ArrayList<>();
                for (var value : observation.getSpacesList()) values.add(space(value));
                values.sort((left, right) -> {
                    int compare = left.catalog().compareTo(right.catalog());
                    if (compare == 0) compare = left.schema().compareTo(right.schema());
                    return compare != 0 ? compare : left.name().compareTo(right.name());
                });
                yield new Found<>(List.copyOf(values));
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original file space list result");
        };
    }

    /** Read the current named storage-profile revision. */
    public ReadResult<StorageProfileSnapshot> findStorageProfileCurrent(String name, Instant deadline,
            MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setStorageProfileCurrent(FileRegistryStorageProfileCurrent.newBuilder().setName(name))
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case STORAGE_PROFILE -> {
                var observation = response.getStorageProfile();
                requireCut(observation.getCut(), deadline);
                yield new Found<>(profile(observation.getProfile()));
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original storage profile lookup result");
        };
    }

    /** Read an exact historical storage-profile incarnation/revision. */
    public ReadResult<StorageProfileSnapshot> findStorageProfileRevision(String name, UUID incarnationId,
            long revision, Instant deadline, MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setStorageProfileRevision(FileRegistryStorageProfileRevision.newBuilder()
                        .setName(name).setIncarnationId(ByteString.copyFrom(uuidBytes(incarnationId)))
                        .setRevision(revision))
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case STORAGE_PROFILE -> {
                var observation = response.getStorageProfile();
                requireCut(observation.getCut(), deadline);
                yield new Found<>(profile(observation.getProfile()));
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original storage profile lookup result");
        };
    }

    /** List all current storage profiles in canonical name order. */
    public ReadResult<List<StorageProfileSnapshot>> listStorageProfiles(Instant deadline,
            MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(instant(deadline))
                .setListStorageProfiles(FileRegistryListStorageProfiles.getDefaultInstance())
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case STORAGE_PROFILES -> {
                var observation = response.getStorageProfiles();
                requireCut(observation.getCut(), deadline);
                List<StorageProfileSnapshot> values = new ArrayList<>();
                for (var value : observation.getProfilesList()) values.add(profile(value));
                values.sort((left, right) -> left.name().compareTo(right.name()));
                yield new Found<>(List.copyOf(values));
            }
            case UNAVAILABLE -> new Rejected<>(reason(response.getUnavailable()));
            default -> throw invalid("Wrong original storage profile list result");
        };
    }

    private ReadFileRegistryResponse read(ReadFileRegistryRequest request, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var response = unary(READ, request, workflow);
        if (!response.hasRoute() || !response.getRoute().equals(route)) {
            throw invalid("File registry read route differs from original route");
        }
        return response;
    }

    private record Phase(ByteString operationId, Instant deadline, MetaCallDeadline workflow) {}

    private static SourceAuthorityMutationReceipt requireReceipt(
            SourceAuthorityMutationRequest original, SourceAuthorityMutationReceipt receipt,
            Phase phase) {
        SourceAuthorityChecks.requireReceipt(original, receipt);
        if (!receipt.hasAppliedRevision()
                || Long.compareUnsigned(receipt.getAppliedRevision(),
                        original.getRoute().getDirectoryRevision()) <= 0) {
            throw invalid("File registry receipt precedes route revision");
        }
        phase.workflow.requireLive();
        return receipt;
    }

    private void requireCut(FileRegistryCut cut, Instant deadline) {
        if (!cut.hasApplied() || !cut.getApplied().hasTerm() || !cut.getApplied().hasNodeId()
                || !cut.getApplied().hasIndex() || cut.getApplied().getIndex() == 0
                || Long.compareUnsigned(cut.getApplied().getIndex(), route.getDirectoryRevision()) < 0
                || !cut.hasObservedAt()) {
            throw invalid("Wrong file registry read cut");
        }
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(cut.getObservedAt());
        if (!observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
            throw invalid("File registry read cut outside original deadline");
        }
    }

    private static FileSpaceSnapshot space(FileRegistryFileSpace value) {
        byte[] id = value.getFileSpaceId().toByteArray();
        if (id.length != 16 || Arrays.equals(id, new byte[16])
                || !value.hasCreatedAt() || !value.hasUpdatedAt()) {
            throw invalid("Invalid file registry space identity or timestamps");
        }
        SpaceType type = switch (value.getSpaceType()) {
            case 1 -> SpaceType.VOLUME;
            case 2 -> SpaceType.STAGE;
            default -> throw invalid("Invalid file registry space type");
        };
        return new FileSpaceSnapshot(uuid(id), type, value.getCatalog(), value.getSchema(),
                value.getName(), value.getExternal(), value.getStorageProfile(), value.getLocation(),
                value.getManagedRoot(), value.getDirectoryEnabled(), value.getComment(),
                value.getOwner(), CurrentAnchorReplyCodec.decodeInstant(value.getCreatedAt()),
                CurrentAnchorReplyCodec.decodeInstant(value.getUpdatedAt()));
    }

    private static StorageProfileSnapshot profile(FileRegistryStorageProfile value) {
        byte[] id = value.getIncarnationId().toByteArray();
        if (id.length != 16 || Arrays.equals(id, new byte[16]) || value.getRevision() <= 0) {
            throw invalid("Invalid storage profile revision identity");
        }
        StorageType type = SourceFileRegistryIntentCodec.storageType(value.getStorageType());
        Map<String, String> options = new HashMap<>();
        byte[] previous = null;
        for (var option : value.getOptionsList()) {
            byte[] key = option.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if (key.length == 0 || previous != null && Arrays.compareUnsigned(previous, key) >= 0
                    || options.put(option.getKey(), option.getValue()) != null) {
                throw invalid("Storage profile options are not strictly canonical");
            }
            previous = key;
        }
        if (options.size() > 64) throw invalid("Storage profile option roster bound");
        return new StorageProfileSnapshot(value.getName(), type, value.getBucket(), value.getPrefix(),
                value.getEndpoint(), value.getRegion(), options, uuid(id), value.getRevision());
    }

    private static SourceAuthorityUnavailable.Reason reason(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED
                || reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED) {
            throw invalid("Unknown file registry status");
        }
        return reason;
    }

    private static byte[] uuidBytes(UUID value) {
        return ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    private static UUID uuid(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    private static AnchorInstant instant(Instant value) {
        return AnchorInstant.newBuilder()
                .setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private <Q extends Message, S extends Message> S unary(MethodDescriptor<Q, S> method, Q request,
            MetaCallDeadline workflow) {
        if (request.getSerializedSize() > MAX_REQUEST) {
            throw new IllegalArgumentException("File registry request bound");
        }
        var response = ClientCalls.blockingUnaryCall(channel, method,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS),
                request);
        workflow.requireLive();
        return response;
    }
}
