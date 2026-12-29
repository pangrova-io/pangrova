package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.metastore.client.StreamDefinitionClient.Control;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Draft;
import org.pangrova.metastore.client.StreamDefinitionClient.Intent;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.metastore.client.StreamDefinitionClient.Table;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** The metadata task owns this instance and its one authenticated statement budget. */
final class MetaStreamDefinitions implements StreamStateStore {
    private static final int MAX_BYTES = 1024 * 1024;
    private static final String PREFIX = "stream:";
    private final StatementExecutionContext context;
    private final MetaQueryJournalPublisher.InitialQueryEvent binding;
    private final CoordinatorMetaCatalogAuthority.Access access;
    private final Scope scope;
    private final SelectedMetaScope metadata;
    private final StreamDefinitionClient authority;
    private final Optional<MetaSourceObjects> objects;
    private final Instant deadline;
    private final java.util.concurrent.atomic.AtomicReference<StreamState> selected =
            new java.util.concurrent.atomic.AtomicReference<>();

    MetaStreamDefinitions(StatementExecutionContext context, CoordinatorMetaCatalogAuthority catalog,
                          Optional<MetaSourceObjects> objects) {
        this.context = context;
        this.objects = objects;
        this.binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var session = context.session();
        var identity = session.userIdentity();
        String tenant = session.tenantId();
        var claim = identity.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) throw denied();
        this.access = catalog.read(tenant, identity.principal());
        this.scope = new Scope(tenant, identity.principal(), access.revision());
        this.metadata = access.runtime().metadataReadScope();
        this.authority = metadata.streamDefinitions();
        this.deadline = List.of(access.deadline(), binding.admissionExpiry(), binding.owner().anchor().expiresAt())
                .stream().min(Instant::compareTo).orElseThrow();
        access.workflow().limit(deadline);
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stream definition requires its original SQL owner");
    }

    private void requireCurrent() {
        access.requireLive();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) throw denied();
    }

    private static String tenantRoot(String tenant) {
        return "streams/definitions/" + Sha256Digests.sha256Hex(tenant) + "/";
    }

    private MetaSourceObjects storage() throws IOException {
        return objects.orElseThrow(() -> new IOException("Missing protected stream definition location"));
    }

    private static Table target(StreamState state) {
        var table = QualifiedTableName.resolve(List.of(state.targetTable().split("\\.", -1)));
        return new Table(table.catalog(), table.schema(), table.table());
    }

    private static UUID checkpoint(StreamState state) {
        String value = state.checkpointId();
        if (!value.startsWith(PREFIX)) throw denied();
        return UUID.fromString(value.substring(PREFIX.length()));
    }

    private record Original(int version, String tenant, String owner, String name, UUID checkpoint,
                            String target, String provider, String format,
                            Map<String, String> source, Map<String, String> properties) {
        static Original from(StreamState state) {
            return new Original(1, state.tenantId(), state.creatorIdentity(), state.streamName(),
                    MetaStreamDefinitions.checkpoint(state), state.targetTable(), state.sourceProvider(),
                    state.sourceFormat(), new TreeMap<>(state.sourceProperties()),
                    new TreeMap<>(state.streamProperties()));
        }

        StreamState materialize(Scope scope, Definition row) throws IOException {
            if (version != 1 || !scope.tenant().equals(tenant) || !scope.principal().equals(owner)
                    || !row.name().equals(name) || !row.checkpoint().equals(checkpoint)) {
                throw new IOException("Changed stream identity");
            }
            var lifecycle = row.suspended() ? StreamLifecycleState.SUSPENDED : StreamLifecycleState.RUNNING;
            var state = StreamState.builder().streamName(name).tenantId(tenant).creatorIdentity(owner)
                    .checkpointId(PREFIX + checkpoint).targetTable(target).sourceProvider(provider)
                    .sourceFormat(format).sourceProperties(source).streamProperties(properties)
                    .schemaVersion(version).createdAt(row.created()).updatedAt(row.updated())
                    .epoch(row.epoch()).lifecycleState(lifecycle).coordinatorId("").build();
            if (!row.table().equals(MetaStreamDefinitions.target(state))) {
                throw new IOException("Changed stream target");
            }
            state.batchOffsetsPerPartition();
            return state;
        }
    }

    static StreamState readOriginal(Scope scope, Definition row, MetaSourceObjects store,
            org.pangrova.metastore.client.MetaCallDeadline workflow, Runnable requireLive) throws IOException {
        String path = store.location().requireRevisionPath(store.provider().storageType(), row.original());
        String prefix = tenantRoot(scope.tenant());
        if (!path.startsWith(prefix) || !path.substring(prefix.length())
                .matches("[0-9a-f]{64}/" + row.digest() + "[.]json")) {
            throw new IOException("Stream original differs from its tenant or digest namespace");
        }
        var bytes = store.read(row.original(), row.digest(), MAX_BYTES,
                workflow, requireLive);
        return JsonMapperFactory.shared().readValue(bytes, Original.class).materialize(scope, row);
    }

    private List<StreamState> read(Optional<String> name) {
        try {
            requireCurrent();
            var result = new ArrayList<StreamState>();
            var rows = metadata.readList(
                    MetadataListRequest.streamDefinitions(StreamState.READ_SCHEMA, scope, name),
                    deadline, access.workflow());
            for (var row : rows) {
                result.add(readOriginal(scope, row, storage(), access.workflow(), this::requireCurrent));
            }
            requireCurrent();
            return List.copyOf(result);
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    @Override public Optional<StreamState> loadState(String name) {
        var current = read(Optional.of(name)).stream().findFirst();
        selected.set(current.orElse(null));
        return current;
    }

    @Override public List<StreamState> listByTenant(String tenant) {
        if (!tenant.equals(scope.tenant())) throw denied();
        return read(Optional.empty());
    }

    private Intent attest(StreamState state, long epoch, StreamDefinitionClient.Operation operation) {
        requireCurrent();
        if (!scope.tenant().equals(state.tenantId()) || !scope.principal().equals(state.creatorIdentity())) {
            throw denied();
        }
        var intent = new Intent(binding.owner(), binding.acceptanceSha256(), scope, target(state),
                state.streamName(), checkpoint(state), epoch, operation);
        CoordinatorMetaSqlSessionAdmission.attestStream(context.session().sqlSessionAdmission().orElseThrow(),
                access.runtime().sourceIssuerAuthority(), intent, deadline, access.workflow());
        requireCurrent();
        return intent;
    }

    private void define(StreamState state) {
        try {
            var storage = storage();
            var provider = access.runtime().streamDefinitionProvider()
                    .orElseThrow(() -> new IOException("Missing definition provider identity"));
            var workflow = access.workflow();
            var actor = provider.requireProviderActor(provider.currentProviderActor(deadline, workflow), workflow);
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(Original.from(state));
            String digest = Sha256Digests.sha256Hex(bytes);
            String path = tenantRoot(scope.tenant()) + Sha256Digests.sha256Hex(context.queryId())
                    + "/" + digest + ".json";
            var prepared = storage.prepare(path, bytes, digest, MAX_BYTES);
            var intent = attest(state, state.epoch(), new Draft(prepared.target(), digest, actor));
            MetaSourceObjects.committed(authority.mutateOrResolve(
                    intent, new SourceObjectTransfer.Reserve(), deadline, workflow));
            storage.transfer(prepared, intent, provider, authority, deadline, workflow, this::requireCurrent);
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    private static PangrovaException unavailable(IOException failure) {
        return new PangrovaException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                "Stream operation could not be confirmed", failure);
    }

    private void control(StreamState state, long epoch, Control action) {
        var intent = attest(state, epoch, action);
        try {
            MetaSourceObjects.committed(authority.mutateOrResolve(intent, action, deadline, access.workflow()));
            requireCurrent();
        } catch (IOException failure) {
            throw unavailable(failure);
        }
    }

    @Override public boolean createState(StreamState state) {
        if (state.epoch() != 0 || state.lifecycleState() != StreamLifecycleState.RUNNING) throw denied();
        String digest = Sha256Digests.sha256Hex(context.queryId());
        var id = java.nio.ByteBuffer.wrap(HexFormat.of().parseHex(digest));
        define(state.toBuilder().checkpointId(PREFIX + new UUID(id.getLong(), id.getLong())).build());
        return true;
    }

    @Override public boolean delete(StreamState state) {
        control(state, Math.incrementExact(state.epoch()), Control.DROP);
        return true;
    }

    @Override public void saveState(StreamState state) {
        saveStateIfEpoch(state, Math.decrementExact(state.epoch()));
    }

    @Override public void saveStateIfEpoch(StreamState state, long expected) {
        var previous = selected.get();
        if (previous == null || !state.streamName().equals(previous.streamName())) {
            throw new StaleEpochException(state.streamName(), expected);
        }
        if (expected < 0 || state.epoch() != Math.incrementExact(expected) || previous.epoch() != expected
                || !previous.checkpointId().equals(state.checkpointId())) {
            throw new StaleEpochException(state.streamName(), expected);
        }
        if (previous.lifecycleState() == state.lifecycleState()) {
            define(state);
            return;
        }
        var action = switch (state.lifecycleState()) {
            case RUNNING -> Control.RESUME;
            case SUSPENDED -> Control.SUSPEND;
            default -> throw denied();
        };
        control(state, state.epoch(), action);
    }
}
