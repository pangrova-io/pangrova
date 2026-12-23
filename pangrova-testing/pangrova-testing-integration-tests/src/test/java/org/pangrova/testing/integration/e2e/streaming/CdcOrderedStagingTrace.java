package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.streaming.api.source.CdcSourceReader;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Observes only call order at the existing SPI; every read and write delegates to the real provider. */
final class CdcOrderedStagingTrace {
    private final List<String> events = new ArrayList<>();

    CatalogHandle observeCatalog(CatalogHandle catalog) {
        return observe(CatalogHandle.class, catalog, (method, args, result) ->
                "getPageSinkProvider".equals(method)
                        ? observeProvider((ConnectorPageSinkProvider) result) : result);
    }

    CdcSourceReader observeSource(CdcSourceReader reader) {
        return observeSource(reader, () -> { });
    }

    CdcSourceReader observeSource(CdcSourceReader reader, Runnable afterDelivery) {
        return observe(CdcSourceReader.class, reader, (method, args, result) -> {
            if ("pollBatch".equals(method) && result instanceof List<?> rows && !rows.isEmpty()) {
                assertThat(rows).hasSize(1);
                events.add("poll");
                afterDelivery.run();
            }
            return result;
        });
    }

    private ConnectorPageSinkProvider observeProvider(ConnectorPageSinkProvider provider) {
        return observe(ConnectorPageSinkProvider.class, provider, (method, args, result) -> {
            if ("createCdcPageSink".equals(method)) {
                events.add("open");
                return observeSink((ConnectorCdcPageSink) result);
            }
            return result;
        });
    }

    private ConnectorCdcPageSink observeSink(ConnectorCdcPageSink sink) {
        return observe(ConnectorCdcPageSink.class, sink, (method, args, result) -> {
            switch (method) {
                case "appendRow" -> events.add(args[1].toString());
                case "finishWithMetadata" -> events.add("finish");
                case "abort" -> events.add("abort");
                case "close" -> events.add("close");
                default -> { }
            }
            return result;
        });
    }

    void assertOrderedCompletion(List<String> expected) {
        assertThat(events).containsExactlyElementsOf(expected);
    }

    private static <T> T observe(Class<T> type, T delegate, Observation observation) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> {
                    try {
                        return observation.afterCall(method.getName(), args, method.invoke(delegate, args));
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }));
    }

    @FunctionalInterface
    private interface Observation {
        Object afterCall(String method, Object[] args, Object result);
    }
}
