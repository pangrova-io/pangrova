package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RetainedPartitionDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.session.ConnectorSession;

import java.lang.reflect.Proxy;
import java.util.HexFormat;
import java.util.Optional;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetSourceRetentionCapabilityTest {
    private final ConnectorTableHandle handle = new ConnectorTableHandle() {};
    private final ConnectorSession session = ConnectorSession.class.cast(Proxy.newProxyInstance(
            ConnectorSession.class.getClassLoader(), new Class<?>[] {ConnectorSession.class},
            (proxy, method, args) -> { throw new AssertionError(method); }));

    @Test
    void versionBindingAcceptsTheExactOssSource() {
        var original = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                "lake.db.records", "7", "LANCE", "table-id", "oss://bucket/records", "a".repeat(64));
        var held = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                original.id(), original.snapshot(), original.format(), original.uuid(), original.location(),
                original.schemaFingerprint());
        assertThatCode(() -> TrainingDatasetSourceRetention.requireOriginalBlobSource(
                original, held, "tenant", "tenant")).doesNotThrowAnyException();
    }

    @Test
    void ordinarySnapshotEnrollmentRequiresBothTableIsolationAndDurableRetention() {
        var unsupported = metadata(TableCapabilities.UNSUPPORTED, true);
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.requireOrdinaryRetentionCapability(
                unsupported, session, handle)).hasMessageContaining("snapshot isolation");

        var isolated = new TableCapabilities(false, false, false, true, false, false,
                Set.of(), Set.of(), WriterFenceKind.NONE);
        var noHold = metadata(isolated, false);
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.requireOrdinaryRetentionCapability(
                noHold, session, handle)).hasMessageContaining("durable snapshot holds");

        var accepted = metadata(isolated, true);
        assertThatCode(() -> TrainingDatasetSourceRetention.requireOrdinaryRetentionCapability(
                accepted, session, handle)).doesNotThrowAnyException();
    }

    @Test
    void selectedSnapshotUseIsIndependentOfFormatNamesAndOrdinaryPinCapability() {
        var selected = new ConnectorReadSelection(handle,
                new ConnectorTableReadMetadata(new ConnectorTableMetadata(new SchemaTableName("db", "records"), List.of(), List.of(), Map.of()), TableDeclarationEvidence.EXACT),
                TableStatistics.UNKNOWN, ReadSnapshotState.SNAPSHOT, OptionalLong.of(7), "selected-source",
                Optional.empty(), Optional.empty(), Optional.empty());
        var metadata = ConnectorMetadata.class.cast(Proxy.newProxyInstance(
                ConnectorMetadata.class.getClassLoader(), new Class<?>[] {ConnectorMetadata.class},
                (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("retainedSnapshotUses");
                    assertThat(args[0]).isSameAs(session);
                    assertThat(args[1]).isSameAs(selected);
                    return Set.of(RetainedSnapshotUse.DIRECT_READ);
                }));
        assertThatCode(() -> TrainingDatasetSourceRetention.requireRetainedSnapshotUse(
                metadata, session, selected, TrainingDatasetReadStrategy.SNAPSHOT)).doesNotThrowAnyException();
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.requireRetainedSnapshotUse(
                metadata, session, selected, TrainingDatasetReadStrategy.MATERIALIZED))
                .hasMessageContaining("not qualified");
    }

    @Test
    void declarationSealsTheExactCatalogVersionAndSchemaBeforeAnyRead() {
        var deployment = new SourceCatalogDeployment("lake", "deployment", 2);
        var name = new QualifiedTableName("lake", "db", "records");
        var selector = new TrainingDatasetDefinitionValidator.SourceSelector(name, "7");
        var schema = HexFormat.of().parseHex("a".repeat(64));
        String location = "oss://bucket/records";
        String membership = "b".repeat(64);
        var source = new AcceptedSourceSnapshot(deployment, "tenant", "table-id", 1, location, 7,
                "_pangrova/prepared/" + membership + ".manifest", new byte[32], schema, 30, "V2", membership, 2);
        var identity = new TableIdentity("LANCE", "table-id", location, HexFormat.of().formatHex(schema));
        var selectedHandle = new ConnectorTableHandle() {
            @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
        };
        var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(new SchemaTableName("db", "records"), List.of(), List.of(), Map.of()), TableDeclarationEvidence.EXACT);
        var selection = new ConnectorReadSelection(selectedHandle, declaration, TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(7), "original-membership",
                Optional.empty(), Optional.empty(), Optional.empty());
        var candidate = new RetainedPartitionDeclaration(selection, source);
        String fingerprint = "1".repeat(64);
        String owner = SnapshotPinOwner.forTrainingDataset("2".repeat(64)).id();
        var hold = TrainingDatasetSourceRetention.declaredPartitionHold(selector, "tenant", deployment,
                fingerprint, owner, candidate);
        assertThat(hold.source().snapshot()).isEqualTo("7");
        assertThat(hold.source().schemaFingerprint()).isEqualTo(identity.schemaFingerprint());
        assertThat(hold.catalogSha256()).isEqualTo(fingerprint);
        assertThat(hold.readIdentity()).isEqualTo("original-membership");

        var wrongSnapshot = new TrainingDatasetDefinitionValidator.SourceSelector(name, "8");
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.declaredPartitionHold(wrongSnapshot, "tenant",
                deployment, fingerprint, owner, candidate)).hasMessageContaining("exact publication");
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.declaredPartitionHold(selector, "another-tenant",
                deployment, fingerprint, owner, candidate)).hasMessageContaining("exact publication");

        var incorrect = new ConnectorTableHandle() {
            @Override public Optional<TableIdentity> tableIdentity() {
                return Optional.of(new TableIdentity("LANCE", "table-id", location, "c".repeat(64)));
            }
        };
        var changed = new RetainedPartitionDeclaration(selection.withHandle(incorrect), source);
        assertThatThrownBy(() -> TrainingDatasetSourceRetention.declaredPartitionHold(selector, "tenant",
                deployment, fingerprint, owner, changed)).hasMessageContaining("exact publication");
    }

    @Test
    void ordinaryS3SnapshotDoesNotEnterPublicOssBlobPublication() {
        assertThat(isOssPublication("s3://bucket/records")).isFalse();
        assertThat(isOssPublication("oss://bucket/records")).isTrue();
    }

    private static boolean isOssPublication(String uri) {
        var id = new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                "tenant", "lake", "db", "dataset");
        var source = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                "lake.db.records", "7", "LANCE", "table-id", uri, "a".repeat(64));
        String owner = SnapshotPinOwner.forTrainingDataset("b".repeat(64)).id();
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256Hex(new byte[] {1});
        var definition = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition(
                new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(id, 1),
                source, List.of("payload"), "AQ==", digest, java.time.Instant.now().plusSeconds(60), owner,
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.SNAPSHOT, "c".repeat(64));
        var unpinned = org.pangrova.ai.control.enums.TrainingDatasetPinState.ABSENT;
        var version = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version(
                definition, org.pangrova.ai.control.enums.TrainingDatasetState.DEFINED, unpinned,
                Optional.empty(), Optional.empty(), Optional.empty());
        var status = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus(
                new org.pangrova.ai.control.feature.DatasetSourceHold(source, "c".repeat(64), "original", owner),
                unpinned);
        return TrainingDatasetStatementService.isPublicOssBlobPublication(version, List.of(status));
    }

    private ConnectorMetadata metadata(TableCapabilities capabilities, boolean providesHold) {
        return ConnectorMetadata.class.cast(Proxy.newProxyInstance(
                ConnectorMetadata.class.getClassLoader(), new Class<?>[] {ConnectorMetadata.class},
                (proxy, method, args) -> {
                    assertThat(args[0]).isSameAs(session);
                    if (method.getName().equals("getTableCapabilities")) {
                        assertThat(args[1]).isSameAs(handle);
                        return capabilities;
                    }
                    if (method.getName().equals("getDatasetSourceHoldPinProvider")) {
                        return providesHold ? Optional.of(SnapshotPinProvider.class.cast(Proxy.newProxyInstance(
                                SnapshotPinProvider.class.getClassLoader(), new Class<?>[] {SnapshotPinProvider.class},
                                (pin, operation, parameters) -> { throw new AssertionError(operation); })))
                                : Optional.empty();
                    }
                    throw new AssertionError(method);
                }));
    }
}
