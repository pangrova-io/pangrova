package org.pangrova.worker.bootstrap.membership;

import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;

import java.util.Optional;

/**
 * Hard Worker registration, lease and task-selection authority. The production implementation is
 * MetaServer's typed WorkerRegistryService; HTTP registration is never used when this authority
 * is installed, and task admission uses the same selected channel and exact Ready lease.
 */
public interface WorkerMembership extends TaskAdmissionAuthority, AutoCloseable {
    void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor);

    void startRenewal(Runnable permanentFence);

    boolean admissionOpen();

    void requireLive();

    void beginDrain();

    void unregisterAfterDrain();

    @Override
    void close();
}
