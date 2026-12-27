package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.worker.WorkerManager;

/** Live identity check for the already pinned peer of an existing FILE operation. */
public interface FileCustodyPeerAuthority extends WorkerManager.ExternalWorkerRegistry {
    /** Check the SHA-256 of the actual TLS leaf against the currently authorized process. */
    boolean verifyFileCustodyPeer(byte[] originalLeafSha256, WorkerRegistrationIdentity expected);
}
