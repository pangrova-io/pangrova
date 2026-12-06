package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.session.ConnectorSession;

import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.Set;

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
