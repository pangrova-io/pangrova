package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.coordinator.bootstrap.LanceRecordedCompactionDeployment.EnrolledPeer;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Local operator enrollment; membership alone is not signed release or runtime qualification. */
record LanceCompactionEnrollmentManifest(int version, List<EnrolledPeer> peers) {
    LanceCompactionEnrollmentManifest {
        peers = LanceCoordinatorRoleEvidence.boundedPeers(peers);
        if (version != 1) {
            throw new IllegalArgumentException("Unsupported Lance compaction enrollment manifest version");
        }
    }

    static List<EnrolledPeer> read(Path path) {
        return StaticCompactionTransport.readManifest(Map.of("manifest-file", path.toString()),
                LanceCompactionEnrollmentManifest.class).peers();
    }
}
