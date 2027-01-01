package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Alter;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Create;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.CreateIfAbsent;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Drop;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.ExternalSnapshot;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.FileSpaceAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Rename;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfile;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.StorageProfileAction;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.Unregister;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.FileRegistryCut;
import org.pangrova.protocol.meta.v1.FileRegistryExternalSnapshots;
import org.pangrova.protocol.meta.v1.FileRegistrySnapshotRegistration;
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
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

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
    private static final int MAX_SNAPSHOT_REGISTRATIONS = 512;
    private static final int MAX_REQUEST = 64 * 1024;
    // The exact original can occupy the entire request limit. Allow framing and the status timestamp.
    private static final int MAX_STAGE_REQUEST = 512 * 1024;
    private static final int MAX_RESPONSE = 4 * 1024 * 1024 + 64 * 1024;
    // The server emits a strictly increasing UTF-8 tuple within one space type.
    private static final Comparator<ByteString> UTF8_ORDER = ByteString.unsignedLexicographicalComparator();
    private static final Comparator<FileRegistryFileSpace> SPACE_ORDER =
            Comparator.comparing(FileRegistryFileSpace::getCatalogBytes, UTF8_ORDER)
                    .thenComparing(FileRegistryFileSpace::getSchemaBytes, UTF8_ORDER)
                    .thenComparing(FileRegistryFileSpace::getNameBytes, UTF8_ORDER);
    private static final MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse>
            MUTATE = SourceAuthorityChecks.mutationMethod(MAX_RESPONSE);
    private static final MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse>
            RESOLVE = SourceAuthorityChecks.resolutionMethod(MAX_RESPONSE);
    private static final MethodDescriptor<ReadFileRegistryRequest, ReadFileRegistryResponse>
            READ = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadFileRegistryMethod(),
                    ReadFileRegistryResponse.parser(), MAX_RESPONSE);

    private final Channel channel;
    private final ReadRoute route;

    FileRegistryAuthorityClient(Channel channel, MetaRoute route) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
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

        private boolean matchesKey(SpaceType type, String expectedCatalog, String expectedSchema, String expectedName) {
            return spaceType == type && catalog.equals(expectedCatalog)
                    && schema.equals(expectedSchema) && name.equals(expectedName);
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

        private boolean matchesDefinition(StorageProfile proposed) {
            return name.equals(proposed.name()) && storageType == proposed.type()
                    && bucket.equals(proposed.bucket()) && prefix.equals(proposed.prefix())
                    && endpoint.equals(proposed.endpoint()) && region.equals(proposed.region())
                    && options.equals(proposed.options());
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

    /** Submit a registered Volume/Stage definition command on this original selected registry driver. */
    public MutationOutcome<FileSpaceSnapshot> mutateFileSpace(
            MetadataConfirmedWriteRequest.FileSpaceDefinition request, MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).mutateOn(this, workflow);
    }

    /** Apply one original Volume/Stage action with exact operation identity and receipt checks. */
    MutationOutcome<FileSpaceSnapshot> mutateFileSpace(SourceCoordinatorActor actor,
            FileSpaceAction action, ByteString operationId, Instant deadline, MetaCallDeadline workflow) {
        var encoded = SourceFileRegistryIntentCodec.fileSpace(actor, action, operationId, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(),
                encoded.originalDeadline())
                .setFileSpace(encoded.envelope())
                .build();
        return mutate(request, workflow, receipt -> {
            if (!receipt.hasFileSpace()) throw invalid("Wrong original file space outcome");
            var outcome = receipt.getFileSpace();
            if (outcome.getAction() != action.tag()) throw invalid("Wrong original file space action");
            FileSpaceSnapshot value = outcome.hasSpace() ? space(outcome.getSpace()) : null;
            if (!matchesFileSpace(action, value, outcome.getChanged())) {
                throw invalid("File space receipt differs from the original action");
            }
            return new Applied<>(value, outcome.getChanged());
        });
    }

    private static boolean matchesFileSpace(FileSpaceAction action, FileSpaceSnapshot space, boolean changed) {
        if (space == null) return action instanceof Drop drop && drop.ifExists() && !changed;
        if (action instanceof Create create) {
            return (changed || create.ifNotExists())
                    && space.matchesKey(create.spaceType(), create.catalog(), create.schema(), create.name());
        }
        if (!changed) return false;
        if (action instanceof Alter alter) {
            return space.matchesKey(alter.spaceType(), alter.catalog(), alter.schema(), alter.name());
        }
        if (action instanceof Rename rename) {
            return space.matchesKey(rename.spaceType(), rename.catalog(), rename.schema(), rename.newName());
        }
        return action instanceof Drop drop
                && space.matchesKey(drop.spaceType(), drop.catalog(), drop.schema(), drop.name());
    }

    /** Submit the original non-secret definition command on this already selected registry driver. */
    public MutationOutcome<StorageProfileSnapshot> mutateStorageProfile(
            MetadataConfirmedWriteRequest.StorageProfileDefinition request, MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).mutateOn(this, workflow);
    }

    /** Apply one original immutable storage-profile action with receipt checks. */
    MutationOutcome<StorageProfileSnapshot> mutateStorageProfile(SourceCoordinatorActor actor,
            StorageProfileAction action, ByteString operationId, Instant deadline, MetaCallDeadline workflow) {
        var encoded = SourceFileRegistryIntentCodec.storageProfile(actor, action, operationId, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(),
                encoded.originalDeadline())
                .setStorageProfile(encoded.envelope())
                .build();
        return mutate(request, workflow, receipt -> {
            if (!receipt.hasStorageProfile()) throw invalid("Wrong original storage profile outcome");
            var outcome = receipt.getStorageProfile();
            if (outcome.getAction() != action.tag()) throw invalid("Wrong original storage profile action");
            StorageProfileSnapshot value = outcome.hasProfile() ? profile(outcome.getProfile()) : null;
            if (!matchesStorageProfile(action, value, outcome.getChanged())) {
                throw invalid("Storage profile receipt differs from the original action");
            }
            return new Applied<>(value, outcome.getChanged());
        });
    }

    private static boolean matchesStorageProfile(StorageProfileAction action, StorageProfileSnapshot profile,
            boolean changed) {
        if (action instanceof Unregister drop) {
            return changed ? profile != null && profile.name().equals(drop.name()) : profile == null;
        }
        if (!(action instanceof CreateIfAbsent create) || profile == null) return false;
        // A name hit returns the existing definition. Only a new revision must match every proposed field.
        if (!changed) return profile.name().equals(create.profile().name());
        return profile.revision() == 1 && profile.matchesDefinition(create.profile());
    }

    /** Meta's receipt for a tenant-scoped declaration. It is not evidence of a managed head. */
    public record Registration(ExternalSnapshot snapshot, Instant registeredAt) {
        private static Registration from(FileRegistrySnapshotRegistration wire) {
            if (!wire.hasRegisteredAt()) throw invalid("Missing registration timestamp");
            return new Registration(new ExternalSnapshot(wire.getTenant(), wire.getDatasetUri(), wire.getVersion(),
                    wire.getManifestPath(), wire.getManifestSha256(), wire.getSchemaSha256()),
                    MetaWireCodec.decodeInstant(wire.getRegisteredAt()));
        }
    }

    /** Resolve a lost acknowledgement using the same authenticated command and operation. */
    public MutationOutcome<Registration> declareSnapshot(SourceCoordinatorActor actor, String principal,
            ExternalSnapshot snapshot, ByteString operation, Instant deadline, MetaCallDeadline workflow) {
        var encoded = SourceFileRegistryIntentCodec.declareSnapshot(actor, principal, snapshot, operation, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(),
                encoded.originalDeadline()).setDeclareSnapshot(encoded.envelope()).build();
        return mutate(request, workflow, receipt -> {
            if (!receipt.hasSnapshotRegistration() || !receipt.getSnapshotRegistration().hasRegistration()) {
                throw invalid("Missing original snapshot declaration");
            }
            var outcome = receipt.getSnapshotRegistration();
            var saved = Registration.from(outcome.getRegistration());
            if (!snapshot.equals(saved.snapshot())) throw invalid("Snapshot declaration differs from original");
            return new Applied<>(saved, outcome.getCreated());
        });
    }

    /** Read one exact version or the bounded, ordered history of one exact tenant and dataset. */
    public ReadResult<List<Registration>> externalSnapshots(String tenant, String principal, String dataset,
            java.util.OptionalLong version, Instant deadline, MetaCallDeadline workflow) {
        var selector = FileRegistryExternalSnapshots.newBuilder()
                .setTenant(tenant).setPrincipal(principal).setDatasetUri(dataset);
        version.ifPresent(selector::setVersion);
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setExternalSnapshots(selector).build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case EXTERNAL_SNAPSHOTS -> {
                var observation = response.getExternalSnapshots();
                requireCut(observation.getCut(), deadline);
                if (observation.getRegistrationsCount() > MAX_SNAPSHOT_REGISTRATIONS) {
                    throw invalid("Too many snapshot registrations");
                }
                List<Registration> values = new ArrayList<>();
                long previous = 0;
                for (var entry : observation.getRegistrationsList()) {
                    var registered = Registration.from(entry);
                    var snapshot = registered.snapshot();
                    if (!tenant.equals(snapshot.tenant()) || !dataset.equals(snapshot.datasetUri())
                            || snapshot.version() <= previous
                            || version.isPresent() && snapshot.version() != version.getAsLong()) {
                        throw invalid("Snapshot declaration outside its exact selection");
                    }
                    previous = snapshot.version();
                    values.add(registered);
                }
                yield new Found<>(List.copyOf(values));
            }
            case UNAVAILABLE -> new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            default -> throw invalid("Wrong original snapshot list result");
        };
    }

    /** Select the current execution and original COPY proof on this Coordinator. */
    public StageDirectoryClient directories() { return new StageDirectoryClient(this, route); }

    public CopySourceAuthorityClient copySources() { return new CopySourceAuthorityClient(this, route); }

    /** Bind the durable Stage request journal to this enrolled Coordinator. */
    public StageImportAuthorityClient stageImports() {
        return new StageImportAuthorityClient(this, route);
    }

    /** The same selected Coordinator and source route own external table metadata. */
    public ExternalRegistrationClient externalRegistrations() {
        return new ExternalRegistrationClient(this, route);
    }

    <T> MutationOutcome<T> mutate(SourceAuthorityMutationRequest original, MetaCallDeadline workflow,
            Function<SourceAuthorityMutationReceipt, Applied<T>> decode) {
        Instant deadline = MetaWireCodec.decodeInstant(original.getAbsoluteDeadline());
        workflow.limit(deadline);
        SourceAuthorityMutationResponse result;
        var dispatched = new AtomicBoolean();
        try {
            result = MetaUnaryInvoker.invoke(channel, MUTATE, original,
                    original.hasStageImport() ? MAX_STAGE_REQUEST : MAX_REQUEST, workflow,
                    () -> dispatched.set(true));
        } catch (StatusRuntimeException failure) {
            if (!dispatched.get()) throw failure;
            // Tonic can return OUT_OF_RANGE while encoding a committed profile receipt.
            // Even a short request may return the full existing profile. Invalid source
            // arguments use INVALID_ARGUMENT and must never trigger a status read.
            var code = failure.getStatus().getCode();
            boolean uncertain = SourceAuthorityChecks.unknownAck(code)
                    || code == Status.Code.OUT_OF_RANGE && original.hasStorageProfile();
            if (!uncertain || Thread.currentThread().isInterrupted() || Context.current().isCancelled()) {
                throw failure;
            }
            return decode.apply(resolve(original, deadline, workflow));
        }
        return switch (result.getResultCase()) {
            case RECEIPT -> decode.apply(requireReceipt(original, result.getReceipt(), workflow));
            case UNAVAILABLE -> {
                var reason = SourceAuthorityChecks.requireReason(result.getUnavailable());
                yield switch (reason) {
                    case DEADLINE, UNAVAILABLE -> decode.apply(resolve(original, deadline, workflow));
                    default -> new Refused<>(reason);
                };
            }
            default -> throw invalid("Absent original file registry result");
        };
    }

    /** A missing receipt only proves absence at one applied prefix. The proposal can still commit. */
    private SourceAuthorityMutationReceipt resolve(SourceAuthorityMutationRequest original, Instant deadline,
            MetaCallDeadline workflow) {
        var statusDeadline = SourceAuthorityChecks.statusDeadline(deadline, workflow);
        workflow.limit(statusDeadline);
        var request = ResolveSourceAuthorityRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build();
        ResolveSourceAuthorityResponse status;
        try {
            status = MetaClient.unary(channel, RESOLVE, request,
                    (original.hasStageImport() ? MAX_STAGE_REQUEST : MAX_REQUEST) + 32, workflow);
        } catch (StatusRuntimeException failure) {
            switch (failure.getStatus().getCode()) {
                case DATA_LOSS, CANCELLED, DEADLINE_EXCEEDED -> throw failure;
                default -> throw Status.UNKNOWN.withDescription("File registry mutation status read failed")
                        .withCause(failure).asRuntimeException();
            }
        }
        switch (status.getResultCase()) {
            case RECEIPT -> {
                return requireReceipt(original, status.getReceipt(), workflow);
            }
            case MISSING -> SourceAuthorityChecks.requireMissing(original, statusDeadline, status.getMissing());
            case UNAVAILABLE -> SourceAuthorityChecks.requireReason(status.getUnavailable());
            default -> throw invalid("Absent file registry mutation status");
        }
        throw Status.UNKNOWN.withDescription("File registry mutation remains unconfirmed").asRuntimeException();
    }

    /** Read one file space by stable UUID through a bounded pinned Meta view. */
    public ReadResult<FileSpaceSnapshot> findFileSpaceById(UUID id, Instant deadline,
            MetaCallDeadline workflow) {
        Objects.requireNonNull(id);
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setFileSpaceById(FileRegistryFileSpaceById.newBuilder()
                        .setFileSpaceId(ByteString.copyFrom(uuidBytes(id))))
                .build();
        return readFileSpace(query, deadline, workflow, value -> value.id().equals(id));
    }

    /** Read one file space by exact type/catalog/schema/name identity. */
    public ReadResult<FileSpaceSnapshot> findFileSpaceByName(SpaceType type, String catalog,
            String schema, String name, Instant deadline, MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setFileSpaceByName(FileRegistryFileSpaceByName.newBuilder()
                        .setSpaceType(type.tag()).setCatalog(catalog).setSchema(schema).setName(name))
                .build();
        return readFileSpace(query, deadline, workflow, value -> value.matchesKey(type, catalog, schema, name));
    }

    private ReadResult<FileSpaceSnapshot> readFileSpace(ReadFileRegistryRequest query, Instant deadline,
            MetaCallDeadline workflow, Predicate<FileSpaceSnapshot> matches) {
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case FILE_SPACE -> {
                var observation = response.getFileSpace();
                requireCut(observation.getCut(), deadline);
                var value = space(observation.getSpace());
                if (!matches.test(value)) throw invalid("File space differs from the requested identity");
                yield new Found<>(value);
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            default -> throw invalid("Wrong original file space lookup result");
        };
    }

    /** Execute the registered file-space list on the original selected file registry. */
    public ReadResult<List<FileSpaceSnapshot>> readList(MetadataFileSpaceListRequest request,
            Instant deadline, MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).readOn(this, deadline, workflow);
    }

    /** List one file-space type within optional catalog/schema filters. */
    ReadResult<List<FileSpaceSnapshot>> listFileSpaces(SpaceType type, String catalog,
            String schema, Instant deadline, MetaCallDeadline workflow) {
        var builder = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setListFileSpaces(FileRegistryListFileSpaces.newBuilder().setSpaceType(type.tag()));
        if (catalog != null) builder.getListFileSpacesBuilder().setCatalog(catalog);
        if (schema != null) builder.getListFileSpacesBuilder().setSchema(schema);
        var response = read(builder.build(), deadline, workflow);
        return switch (response.getResultCase()) {
            case FILE_SPACES -> {
                var observation = response.getFileSpaces();
                requireCut(observation.getCut(), deadline);
                List<FileSpaceSnapshot> values = new ArrayList<>(observation.getSpacesCount());
                var ids = new HashSet<UUID>();
                FileRegistryFileSpace previous = null;
                for (var entry : observation.getSpacesList()) {
                    var value = space(entry);
                    if (value.spaceType() != type || catalog != null && !catalog.equals(value.catalog())
                            || schema != null && !schema.equals(value.schema())) {
                        throw invalid("File space outside the requested list filters");
                    }
                    if (!ids.add(value.id()) || previous != null && SPACE_ORDER.compare(previous, entry) >= 0) {
                        throw invalid("Duplicate or out-of-order file space");
                    }
                    values.add(value);
                    previous = entry;
                }
                yield new Found<>(List.copyOf(values));
            }
            case UNAVAILABLE -> new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            default -> throw invalid("Wrong original file space list result");
        };
    }

    /** Read the current named storage-profile revision. */
    public ReadResult<StorageProfileSnapshot> findStorageProfileCurrent(String name, Instant deadline,
            MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStorageProfileCurrent(FileRegistryStorageProfileCurrent.newBuilder().setName(name))
                .build();
        return readStorageProfile(query, deadline, workflow, value -> value.name().equals(name));
    }

    /** Read an exact historical storage-profile incarnation/revision. */
    public ReadResult<StorageProfileSnapshot> findStorageProfileRevision(String name, UUID incarnationId,
            long revision, Instant deadline, MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStorageProfileRevision(FileRegistryStorageProfileRevision.newBuilder()
                        .setName(name).setIncarnationId(ByteString.copyFrom(uuidBytes(incarnationId)))
                        .setRevision(revision))
                .build();
        return readStorageProfile(query, deadline, workflow, value -> value.name().equals(name)
                && value.incarnationId().equals(incarnationId) && value.revision() == revision);
    }

    private ReadResult<StorageProfileSnapshot> readStorageProfile(ReadFileRegistryRequest query, Instant deadline,
            MetaCallDeadline workflow, Predicate<StorageProfileSnapshot> matches) {
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case STORAGE_PROFILE -> {
                var observation = response.getStorageProfile();
                requireCut(observation.getCut(), deadline);
                var value = profile(observation.getProfile());
                if (!matches.test(value)) throw invalid("Storage profile differs from the requested identity");
                yield new Found<>(value);
            }
            case MISSING -> {
                requireCut(response.getMissing().getCut(), deadline);
                yield new Missing<>();
            }
            case UNAVAILABLE -> new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            default -> throw invalid("Wrong original storage profile lookup result");
        };
    }

    /** List all current storage profiles in canonical name order. */
    public ReadResult<List<StorageProfileSnapshot>> listStorageProfiles(Instant deadline,
            MetaCallDeadline workflow) {
        var query = ReadFileRegistryRequest.newBuilder()
                .setRoute(route).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setListStorageProfiles(FileRegistryListStorageProfiles.getDefaultInstance())
                .build();
        var response = read(query, deadline, workflow);
        return switch (response.getResultCase()) {
            case STORAGE_PROFILES -> {
                var observation = response.getStorageProfiles();
                requireCut(observation.getCut(), deadline);
                List<StorageProfileSnapshot> values = new ArrayList<>(observation.getProfilesCount());
                ByteString previous = null;
                for (var entry : observation.getProfilesList()) {
                    var name = entry.getNameBytes();
                    if (previous != null && UTF8_ORDER.compare(previous, name) >= 0) {
                        throw invalid("Duplicate or out-of-order storage profile name");
                    }
                    values.add(profile(entry));
                    previous = name;
                }
                yield new Found<>(List.copyOf(values));
            }
            case UNAVAILABLE -> new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
            default -> throw invalid("Wrong original storage profile list result");
        };
    }

    ReadFileRegistryResponse read(ReadFileRegistryRequest request, Instant deadline,
            MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, READ, request, MAX_REQUEST, workflow);
        if (!response.hasRoute() || !response.getRoute().equals(route)) {
            throw invalid("File registry read route differs from original route");
        }
        return response;
    }

    private static SourceAuthorityMutationReceipt requireReceipt(
            SourceAuthorityMutationRequest original, SourceAuthorityMutationReceipt receipt,
            MetaCallDeadline workflow) {
        SourceAuthorityChecks.requireReceipt(original, receipt);
        if (!receipt.hasAppliedRevision()
                || Long.compareUnsigned(receipt.getAppliedRevision(),
                        original.getRoute().getDirectoryRevision()) <= 0) {
            throw invalid("File registry receipt precedes route revision");
        }
        workflow.requireLive();
        return receipt;
    }

    void requireCut(FileRegistryCut cut, Instant deadline) {
        if (!cut.hasApplied() || !cut.hasObservedAt()) throw invalid("Incomplete file registry read cut");
        ReadObservationChecks.requireObservation(route, cut.getApplied(), cut.getObservedAt(), deadline);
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
                value.getOwner(),
                ReadObservationChecks.requireInstant(value.getCreatedAt(), "Invalid file space creation time"),
                ReadObservationChecks.requireInstant(value.getUpdatedAt(), "Invalid file space update time"));
    }

    private static StorageProfileSnapshot profile(FileRegistryStorageProfile value) {
        byte[] id = value.getIncarnationId().toByteArray();
        if (id.length != 16 || Arrays.equals(id, new byte[16]) || value.getRevision() <= 0) {
            throw invalid("Invalid storage profile revision identity");
        }
        StorageType type = SourceFileRegistryIntentCodec.storageType(value.getStorageType());
        Map<String, String> options = new HashMap<>();
        ByteString previous = null;
        for (var option : value.getOptionsList()) {
            var key = option.getKeyBytes();
            if (key.isEmpty() || previous != null && UTF8_ORDER.compare(previous, key) >= 0
                    || options.put(option.getKey(), option.getValue()) != null) {
                throw invalid("Storage profile options are not strictly canonical");
            }
            previous = key;
        }
        if (options.size() > 64) throw invalid("Storage profile option roster bound");
        return new StorageProfileSnapshot(value.getName(), type, value.getBucket(), value.getPrefix(),
                value.getEndpoint(), value.getRegion(), options, uuid(id), value.getRevision());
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
}
