package org.pangrova.connector.paimon;

import com.google.protobuf.ByteString;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonInsertContext;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.paimon.PaimonServingAppendPlanningTest.initial;
import static org.pangrova.connector.paimon.PaimonServingAppendPlanningTest.session;

/** Exercises the real serving plugin and issued Worker binding without opening a sink or publishing a head. */
class PaimonInitialWriteAdmissionTest {
    private static final SchemaTableName TABLE = new SchemaTableName("db", "events");

    @Test
    void firstInsertReopensOnlyForTheOriginalAllocation(@TempDir Path drafts) {
        var source = initial(Map.of("primary-key", "id", "bucket", "1"));
        var state = new AtomicReference<>(source);
        var raw = source.declaration();
        var connector = new PaimonConnectorFactory(ignored -> {
            throw new AssertionError("Planning cannot access storage");
        }).create("lake", raw.properties(), context(state));
        var caller = session();
        var metadata = connector.getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        assertThat(metadata.supportsOriginalSdkInsert(caller, table)).isTrue();
        assertThat(metadata.getTableCapabilities(caller, table).supportsWrite()).isFalse();
        var output = (PaimonOutputTableHandle) metadata.beginInsert(caller, table);
        var selection = output.authoritativeAppend().orElseThrow();
        assertThat(selection.parent()).isEmpty();
        assertThat(selection.snapshot()).isZero();
        assertThat(selection.workerBaseSnapshot()).isEqualTo(-1);
        assertThat(selection.revision()).isEqualTo(source.revision());
        assertThat(selection.root()).isEqualTo(source.root());
        assertThat(selection.seed()).isEqualTo(source.seed());
        var binding = binding(connector.getOutputHandleCodec(), raw, output);
        var format = new PaimonSdkCatalogFormat();
        format.requireOriginalOutput(raw, selection, binding);
        var journal = new PaimonCatalogFormat.JournalIntent(TABLE.toString(), "INSERT", -1,
                binding.toByteArray(), "a".repeat(64), true);
        format.verifyPlannedAppend(journal, raw, source.root(), source.revision(), 0);
        format.requireSeedOutput(journal, source.seed());
        assertThatThrownBy(() -> format.verifyPlannedAppend(journal, raw, source.root(), UUID.randomUUID(), 0))
                .isInstanceOf(IllegalArgumentException.class);
        var foreign = initial(Map.of("primary-key", "id", "bucket", "2"));
        assertThatThrownBy(() -> format.requireSeedOutput(journal, foreign.seed()))
                .isInstanceOf(IllegalArgumentException.class);
        var request = request(binding);
        assertThat(format.isIssuedWorkerAppend(request)).isTrue();
        var allocation = format.allocateWorker(request, raw, selection);
        assertThat(allocation.original().baseSnapshot()).isEqualTo(-1);
        assertThat(allocation.original().parentRevision()).isEqualTo(source.revision());
        assertThat(allocation.original().seal()).isEqualTo(CanonicalTaskAdmissionSeals.create(request));

        state.set(new PaimonServingCatalog.Initial(source.root(), UUID.randomUUID(), source.seed(), raw));
        assertThatThrownBy(() -> metadata.beginInsert(caller, table)).hasMessageContaining("empty head changed");
        assertThat(format.reopenWorkerAdmission(request, raw)).isEqualTo(allocation);
        var authority = (PaimonTaskReadAccess) Proxy.newProxyInstance(PaimonTaskReadAccess.class.getClassLoader(),
                new Class<?>[] {PaimonTaskReadAccess.class}, (proxy, method, args) -> {
                    if (!method.getName().equals("requireOriginal")) throw new AssertionError(method);
                    if (!allocation.equals(args[0])) throw new SecurityException("Different task admission");
                    return null;
                });
        var resources = format.workerAppendResources(request, raw, raw.properties(), caller, authority, drafts, 1048576);
        assertThat(resources.outputHandle()).isEqualTo(output);
        assertThat(resources.columns()).containsExactly("id");
        var differentWorker = request(binding);
        assertThatThrownBy(() -> format.workerAppendResources(differentWorker, raw, raw.properties(), caller,
                authority, drafts, 1048576)).isInstanceOf(SecurityException.class);
        var crossTenant = request.toBuilder().setSecurity(request.getSecurity().toBuilder().setTenantId("other"));
        assertThatThrownBy(() -> format.reopenWorkerAdmission(crossTenant.build(), raw))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("NETWORK append");
    }

    @Test
    void statementContextRechecksTheOriginalTargetBeforeResolutionAndPlanning() {
        var source = initial(Map.of("primary-key", "id", "bucket", "1"));
        var current = new AtomicReference<>(source);
        var owner = new QueryOwner();
        var caller = session("tenant", "writer", Optional.of(owner));
        var context = new PaimonInsertContext(source, Optional.empty(), caller, () -> {
            if (!source.equals(current.get())) throw new SecurityException("Declaration changed");
        });
        var connector = new PaimonConnectorFactory(ignored -> {
            throw new AssertionError("Planning cannot access storage");
        }).create("lake", source.declaration().providerProperties(), context);
        var metadata = connector.getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        var output = (PaimonOutputTableHandle) metadata.beginInsert(caller, table);
        var selected = output.authoritativeAppend().orElseThrow();
        assertThat(selected.root()).isEqualTo(source.root());
        assertThat(selected.revision()).isEqualTo(source.revision());
        assertThat(selected.seed()).isEqualTo(source.seed());
        assertThat(selected.parent()).isEmpty();
        var request = request(binding(connector.getOutputHandleCodec(), source.declaration(), output));
        var admission = new PaimonSdkCatalogFormat().allocateWorker(request, source.declaration(), selected);
        assertThat(admission.original().seal()).isEqualTo(CanonicalTaskAdmissionSeals.create(request));
        var other = session("another", "writer", Optional.of(owner));
        assertThatThrownBy(() -> metadata.getTableHandle(other, TABLE)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.beginInsert(other, table))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("another tenant or catalog");
        assertThatThrownBy(() -> metadata.getTableHandle(caller, new SchemaTableName("other", "events")))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.getTableHandle(caller, new SchemaTableName("db", "other")))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> context.select(caller, new SourceTableKey("tenant", TABLE), OptionalLong.of(1)))
                .isInstanceOf(SecurityException.class);
        current.set(new PaimonServingCatalog.Initial(source.root(), UUID.randomUUID(), source.seed(),
                source.declaration()));
        assertThatThrownBy(() -> metadata.getTableHandle(caller, TABLE))
                .isInstanceOf(SecurityException.class).hasMessage("Declaration changed");
        assertThatThrownBy(() -> metadata.beginInsert(caller, table))
                .isInstanceOf(SecurityException.class).hasMessage("Declaration changed");
    }

    @Test
    void statementRequiresTheSameActorAndOpenCreationOwnerEvenForTheSameQueryId() {
        var source = initial(Map.of("primary-key", "id", "bucket", "1"));
        var owner = new QueryOwner();
        var caller = session("tenant", "writer", Optional.of(owner));
        assertThatThrownBy(() -> new PaimonInsertContext(source, Optional.empty(), session(), owner::requireDrained))
                .isInstanceOf(SecurityException.class);
        var context = new PaimonInsertContext(source, Optional.empty(), caller, owner::requireDrained);
        var connector = new PaimonConnectorFactory(ignored -> {
            throw new AssertionError("Planning cannot access storage");
        }).create("lake", source.declaration().providerProperties(), context);
        var metadata = connector.getMetadata(caller);
        var table = metadata.getTableHandle(caller, TABLE);
        var otherUser = session("tenant", "reader", Optional.of(owner));
        var otherOwner = session("tenant", "writer", Optional.of(new QueryOwner()));
        var key = new SourceTableKey("tenant", TABLE);
        for (var wrong : java.util.Arrays.asList(otherUser, otherOwner, session(), null,
                session("other", "writer", Optional.of(owner)))) {
            assertThatThrownBy(() -> context.initial(wrong, key)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> context.select(wrong, key, OptionalLong.empty()))
                    .isInstanceOf(SecurityException.class);
        }
        for (var wrong : java.util.List.of(otherUser, otherOwner, session())) {
            assertThatThrownBy(() -> metadata.getTableHandle(wrong, TABLE)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.beginInsert(wrong, table)).isInstanceOf(SecurityException.class);
        }
        var same = session("tenant", "writer", Optional.of(owner));
        assertThat(metadata.beginInsert(same, table)).isInstanceOf(PaimonOutputTableHandle.class);
        owner.closed = true;
        assertThatThrownBy(() -> metadata.getTableHandle(caller, TABLE)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.beginInsert(caller, table)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(context.requireCurrent()::run).isInstanceOf(SecurityException.class);
    }

    private static final class QueryOwner implements ConnectorQueryAuthority {
        private boolean closed;
        private int operations;

        @Override public String queryId() { return "query"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() { assertThat(operations).isZero(); }
        @Override public ConnectorQueryOperation enterOperation() {
            if (closed) throw new IllegalStateException("Query closed");
            operations++;
            return () -> operations--;
        }
    }

    private static ConnectorContext context(AtomicReference<PaimonServingCatalog.Initial> state) {
        var host = (ManagedSourceCatalog) Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, PaimonServingCatalog.Provider.class,
                        PaimonServingCatalog.class}, (proxy, method, args) -> {
                    if (method.getName().equals("paimonServingCatalog")) return proxy;
                    var arguments = args.length > 0
                            && args[0] instanceof org.pangrova.connector.api.session.ConnectorSession
                            ? java.util.Arrays.copyOfRange(args, 1, args.length) : args;
                    assertThat(arguments[0]).isEqualTo(new SourceTableKey("tenant", TABLE));
                    if (method.getName().equals("initial")) return Optional.of(state.get());
                    if (!method.getName().equals("select")) throw new AssertionError(method);
                    assertThat(arguments[1]).isEqualTo(OptionalLong.empty());
                    return Optional.empty();
                });
        return new ConnectorContext() {
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
        };
    }

    private static WriteOutputBinding binding(ConnectorOutputHandleCodec codec, SourceCatalogDeclaration raw,
            PaimonOutputTableHandle output) {
        byte[] payload = codec.serialize(output);
        var decoded = codec.deserialize(codec.codecVersion(), payload);
        assertThat(decoded).isEqualTo(output);
        var deployment = raw.deployment();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(raw.provider())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(raw));
        var handle = SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(payload))
                .setPayloadChecksum(ProtocolChecksums.sha256(payload))
                .addAllWriteColumnNames(codec.writeColumnNames(decoded));
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder().setCatalog(catalog)
                .setOutputHandle(handle)).build();
    }

    private static TaskRequest request(WriteOutputBinding binding) {
        var request = CanonicalTaskRequestTestFixture.builder("paimon-issued", "query", 1, 0,
                TaskKind.TASK_KIND_WRITE, new byte[] {1, 2, 3});
        request.getAttemptBuilder().setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId(UUID.randomUUID().toString()).setIncarnationId(UUID.randomUUID().toString()));
        request.getSecurityBuilder().setPrincipal(session().getUser());
        return request.setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                .setTargetTable("lake.db.events").setWriteMode("INSERT")
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setOutputBinding(binding))).build();
    }
}
