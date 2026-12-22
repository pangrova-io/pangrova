package org.pangrova.testing.integration.catalog;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** One real PostgreSQL transaction at a time, isolated to the original multipart journal. */
final class MultipartCommitLoss {
    enum Outcome { NORMAL, COMMITTED, ROLLED_BACK }

    private final Outcome outcome;
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicInteger injected = new AtomicInteger();

    MultipartCommitLoss(Outcome outcome) {
        this.outcome = outcome;
    }

    int injections() {
        return injected.get();
    }

    boolean rollback() {
        return outcome == Outcome.ROLLED_BACK;
    }

    void arm() {
        if (outcome != Outcome.NORMAL && !armed.compareAndSet(false, true)) {
            throw new AssertionError("The preceding journal operation did not reach its transaction boundary");
        }
    }

    DataSource wrap(DataSource original) {
        if (outcome == Outcome.NORMAL) return original;
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class}, (ignored, method, args) -> {
                    Object result = invoke(original, method, args);
                    return result instanceof Connection connection ? track(connection) : result;
                });
    }

    private Connection track(Connection connection) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (ignored, method, args) -> {
                    if (method.getName().equals("commit") && armed.compareAndSet(true, false)) {
                        if (rollback()) connection.rollback();
                        else connection.commit();
                        injected.incrementAndGet();
                        throw new SQLException("Lost multipart transaction reply", "08006");
                    }
                    return invoke(connection, method, args);
                });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
