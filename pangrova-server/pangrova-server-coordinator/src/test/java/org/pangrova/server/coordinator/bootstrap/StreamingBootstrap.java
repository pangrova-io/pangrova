package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.streaming.api.checkpoint.StreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.StreamDdlContext;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;

/** Source, conversion and checkpoint dependencies for journaled CDC execution. */
final class StreamingBootstrap {
    private final StreamDdlExecutor ddlExecutor;
    private final StreamStateStore stateStore;
    private final StreamOffsetStore offsetStore;
    private final CdcSourceRegistry sources;
    private final CdcRecordConverterRegistry converters;
    private final CoordinatorBootstrapConfig.RealtimeEventIoBudget eventIoBudget;

    StreamingBootstrap(StreamStateStore states, StreamOffsetStore offsets,
            CoordinatorBootstrapConfig.RealtimeEventIoBudget eventIoBudget) {
        this.eventIoBudget = java.util.Objects.requireNonNull(eventIoBudget);
        var loader = StreamingBootstrap.class.getClassLoader();
        stateStore = java.util.Objects.requireNonNull(states, "stream states");
        offsetStore = java.util.Objects.requireNonNull(offsets, "stream checkpoints");
        sources = CdcSourceRegistry.discover(loader);
        converters = CdcRecordConverterRegistry.discover(loader);
        ddlExecutor = new StreamDdlExecutor(new StreamDdlContext(
                stateStore, converters, sources));
    }

    CoordinatorBootstrapConfig.RealtimeEventIoBudget eventIoBudget() { return eventIoBudget; }
    StreamStateStore stateStore() { return stateStore; }
    StreamOffsetStore offsetStore() { return offsetStore; }
    CdcSourceRegistry sourceRegistry() { return sources; }
    CdcRecordConverterRegistry converterRegistry() { return converters; }

    StreamDdlExecutor getDdlExecutor() {
        return ddlExecutor;
    }
}
