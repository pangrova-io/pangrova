package org.pangrova.worker.bootstrap.membership;

import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;

import java.util.Optional;

/**
 * Hard Worker registration and lease authority. The production implementation is
 * MetaServer's typed WorkerRegistryService; HTTP registration is never used when
 * this authority is installed.
 */
public interface WorkerMembership extends AutoCloseable {
    void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor);

    void startRenewal(Runnable permanentFence);

    boolean admissionOpen();

    void requireLive();

    void beginDrain();

    void unregisterAfterDrain();

    @Override
    void close();
}
