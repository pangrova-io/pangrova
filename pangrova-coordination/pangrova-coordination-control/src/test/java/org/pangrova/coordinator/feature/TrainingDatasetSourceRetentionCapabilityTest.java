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
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.session.ConnectorSession;

import java.lang.reflect.Proxy;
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
                new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                        new SchemaTableName("db", "records"), List.of(), Map.of()), TableDeclarationEvidence.EXACT),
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

    private ConnectorMetadata metadata(TableCapabilities capabilities, boolean providesHold) {
        return ConnectorMetadata.class.cast(Proxy.newProxyInstance(
                ConnectorMetadata.class.getClassLoader(), new Class<?>[] {ConnectorMetadata.class},
                (proxy, method, args) -> {
                    assertThat(args[0]).isSameAs(session);
                    if (method.getName().equals("getTableCapabilities")) {
                        assertThat(args[1]).isSameAs(handle);
                        return capabilities;
                    }
                    if (method.getName().equals("getRetainedSnapshotPinProvider")) {
                        return providesHold ? Optional.of(SnapshotPinProvider.class.cast(Proxy.newProxyInstance(
                                SnapshotPinProvider.class.getClassLoader(), new Class<?>[] {SnapshotPinProvider.class},
                                (pin, operation, parameters) -> { throw new AssertionError(operation); })))
                                : Optional.empty();
                    }
                    throw new AssertionError(method);
                }));
    }
}
