package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.session.ConnectorSession;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalRetainedInputQualificationTest {
    @Test
    void deniedDestinationNeverUsesLegacyTableLimit() {
        var calls = new ArrayList<String>();
        var context = new Context(calls, false);
        assertThatThrownBy(() -> QueryPipelineExecutor.requireRetainedInputTarget(
                context.metadata(), context.session(), context.table(), true))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("No signed P2 source");
        assertThat(calls).containsExactly("qualify");
    }

    @Test
    void typedRetainedLimitsComeFromActualQualifiedConnectorNotLegacyTableHandle() {
        var calls = new ArrayList<String>();
        var context = new Context(calls, true);
        assertThat(QueryPipelineExecutor.requireRetainedInputTarget(
                context.metadata(), context.session(), context.table(), true)).contains(context.limits());
        assertThat(QueryPipelineExecutor.requireRetainedInputTarget(
                context.metadata(), context.session(), context.table(), false)).isEmpty();
        assertThat(calls).containsExactly("qualify", "limits", "qualify");
    }

    private record Context(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle table, NativeOriginalInputLimits limits) {
        private Context(List<String> calls, boolean signed) {
            this(calls, signed, new NativeOriginalInputLimits(4096, 8192, 16384, 2));
        }

        private Context(List<String> calls, boolean signed, NativeOriginalInputLimits limits) {
            this((ConnectorMetadata) Proxy.newProxyInstance(ConnectorMetadata.class.getClassLoader(),
                            new Class<?>[]{ConnectorMetadata.class}, (proxy, method, args) -> switch (method.getName()) {
                                case "requireOriginalInputWriteQualification" -> {
                                    calls.add("qualify");
                                    assertThat(args[2]).isEqualTo(true);
                                    if (!signed) throw new IllegalStateException("No signed P2 source");
                                    yield null;
                                }
                                case "sqlOriginalInputLimits" -> {
                                    calls.add("limits");
                                    yield Optional.of(limits);
                                }
                                default -> throw new AssertionError(method.getName());
                            }),
                    (ConnectorSession) Proxy.newProxyInstance(ConnectorSession.class.getClassLoader(),
                            new Class<?>[]{ConnectorSession.class}, (proxy, method, args) -> {
                                throw new AssertionError(method.getName());
                            }),
                    new ConnectorTableHandle() {
                        @Override public Optional<NativeOriginalInputLimits> sqlOriginalInputLimits() {
                            throw new AssertionError("Old table handle must not decide the current retained write");
                        }
                    }, limits);
        }
    }
}
