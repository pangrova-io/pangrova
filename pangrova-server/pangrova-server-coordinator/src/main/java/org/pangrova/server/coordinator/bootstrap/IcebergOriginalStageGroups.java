package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;

import java.util.Map;
import java.util.Objects;

/** Coordinator-side original-task input selection. A remote Worker never supplies an object list to this port. */
@Internal
public final class IcebergOriginalStageGroups {
    private final ConnectorServiceAccess plugins;
    private final Map<String, String> resolved;
    private final int windowBytes;
    private final int readStreams;
    private final boolean deleteAware;

    /** The already qualified host supplies its isolated artifacts and bounded metadata reader. */
    public IcebergOriginalStageGroups(ConnectorServiceAccess plugins, Map<String, String> resolved,
            int windowBytes, int readStreams) {
        this(plugins, resolved, windowBytes, readStreams, false);
    }

    /** The existing bounded metadata role may be explicitly qualified for its original V3 group. */
    public IcebergOriginalStageGroups(ConnectorServiceAccess plugins, Map<String, String> resolved,
            int windowBytes, int readStreams, boolean deleteAware) {
        this.deleteAware = deleteAware;
        this.plugins = Objects.requireNonNull(plugins);
        this.resolved = Map.copyOf(resolved);
        if (windowBytes <= 0 || readStreams <= 0) {
            throw new IllegalArgumentException("Original Iceberg group verification needs bounded reads");
        }
        this.windowBytes = windowBytes;
        this.readStreams = readStreams;
    }

    /** Called only with an independently reopened V249 stage, never a peer-provided source or request projection. */
    public IcebergCompactionAdmission.StageObjects open(IcebergCompactionAdmission.StageSource original) {
        var header = IcebergCompactionPlanningFormat.StageHeader.of(original);
        var limit = header.request().attempt().plan().budget().maxWorkingSetBytesPerGroup();
        if ((long) windowBytes * readStreams > limit) {
            throw new IllegalArgumentException("Original Iceberg group verification exceeds its admitted budget");
        }
        original.requireActive().run();
        var host = ConnectorServiceLease.captureHostContext();
        try (var plugin = plugins.acquireService(header.declaration().provider(), IcebergCompactionPlanningFormat.class)
                .orElseThrow(() -> new IllegalStateException("Original Iceberg group role is unavailable"))) {
            var members = plugin.call(format -> format.originalStageInputs(header, resolved, windowBytes,
                    readStreams, deleteAware, host.callback(original.requireActive())));
            original.requireActive().run();
            return original.groups().open(members);
        }
    }
}
