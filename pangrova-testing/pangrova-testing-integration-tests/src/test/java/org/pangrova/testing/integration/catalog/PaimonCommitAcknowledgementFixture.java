package org.pangrova.testing.integration.catalog;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Real commits execute before their local acknowledgement is lost; no catalog or SDK result is synthesized. */
final class PaimonCommitAcknowledgementFixture {
    private final AtomicBoolean sealReplyLost = new AtomicBoolean();
    private final AtomicInteger sealUpdates = new AtomicInteger();
    private final AtomicBoolean startReplyLost = new AtomicBoolean();
    private final AtomicBoolean retainReplyLost = new AtomicBoolean();
    private final AtomicBoolean publishReplyLost = new AtomicBoolean();
    private final AtomicBoolean interruptedBeforePublication = new AtomicBoolean();
    private final boolean interruptPublication;
    private final DataSource source;

    PaimonCommitAcknowledgementFixture(DataSource delegate, boolean interruptPublication) {
        this.interruptPublication = interruptPublication;
        source = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (proxy, method, arguments) -> {
                    Object result = invoke(delegate, method, arguments);
                    return result instanceof Connection connection ? wrap(connection) : result;
                });
    }

    DataSource source() { return source; }

    void requireStageSealReplyLost(int expectedStages) {
        assertThat(sealReplyLost).isTrue();
        assertThat(sealUpdates).hasValue(expectedStages);
    }

    void requireAllRepliesLost() {
        assertThat(startReplyLost).isTrue();
        assertThat(retainReplyLost).isTrue();
        assertThat(publishReplyLost).isTrue();
    }

    void requireInterruptedAfterRetention() {
        assertThat(startReplyLost).isTrue();
        assertThat(retainReplyLost).isTrue();
        assertThat(interruptedBeforePublication).isTrue();
        assertThat(publishReplyLost).isFalse();
    }

    private Connection wrap(Connection connection) {
        var phase = new java.util.concurrent.atomic.AtomicReference<AtomicBoolean>();
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("prepareStatement") && arguments[0] instanceof String sql) {
                        if (sql.contains("UPDATE paimon_compaction_stage_executions")
                                && sql.contains("SET sealed_at=clock_timestamp()")) {
                            sealUpdates.incrementAndGet();
                            phase.set(sealReplyLost);
                        } else if (sql.contains("INSERT INTO paimon_compaction_preparation_starts(")) {
                            phase.set(startReplyLost);
                        } else if (sql.contains("INSERT INTO paimon_catalog_preparations(")) {
                            phase.set(retainReplyLost);
                        } else if (sql.contains("UPDATE table_control_maintenance_run")
                                && sql.contains("SET state='SUCCEEDED',version_after=?")) {
                            phase.set(publishReplyLost);
                        }
                    }
                    if (method.getName().equals("commit")) {
                        var marker = phase.getAndSet(null);
                        if (marker == publishReplyLost && interruptPublication
                                && interruptedBeforePublication.compareAndSet(false, true)) {
                            // Leave the actual already retained proposal intact, but roll back this pointer
                            // transaction before its commit. The next real owner may finish only that proposal.
                            connection.rollback();
                            throw new SQLException("Controlled interruption before original publication commit");
                        }
                        Object committed = invoke(connection, method, arguments);
                        if (marker != null && marker.compareAndSet(false, true)) {
                            throw new SQLException("Controlled acknowledgement loss after actual Paimon commit");
                        }
                        return committed;
                    }
                    return invoke(connection, method, arguments);
                });
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
