package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.ServiceLoader;

/** Host-side stage-channel projection. Only configured roles can install a classloader-isolated format backend. */
@Internal
public interface WorkerCompactionStageRole {
    String name();

    /** A role may need the original Worker certificate on its private reverse channel. */
    default boolean needsRegisteredWorkerCertificate() { return false; }

    CompactionWorkerResources resources(WorkerCatalogRuntime catalogs, CompactionStageChannel channel,
            Path directory, long fileLimit, long spoolLimit, PangrovaConfiguration config);

    /** Explicit name selection: discovery neither enables a role nor supplies a storage grant. */
    static List<WorkerCompactionStageRole> selected(String selection) {
        var available = new HashMap<String, WorkerCompactionStageRole>();
        var loader = WorkerCompactionStageRole.class.getClassLoader();
        for (var role : ServiceLoader.load(WorkerCompactionStageRole.class, loader)) {
            if (available.putIfAbsent(role.name(), role) != null) {
                throw new IllegalStateException("Duplicate installed compaction stage role");
            }
        }
        var selected = new ArrayList<WorkerCompactionStageRole>();
        var names = new HashSet<String>();
        for (var part : selection.split(",", -1)) {
            var id = part.strip();
            if (!available.containsKey(id) || !names.add(id)) {
                throw new IllegalArgumentException("Expected unique installed compaction stage roles");
            }
            selected.add(available.get(id));
        }
        return List.copyOf(selected);
    }
}
