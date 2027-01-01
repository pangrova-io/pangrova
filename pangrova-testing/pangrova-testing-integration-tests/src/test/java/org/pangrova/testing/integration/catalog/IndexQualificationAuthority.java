package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.server.coordinator.bootstrap.MetaOrdinaryFixture;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/** Uses the running Meta deployment for grants, Worker registration and every owner-specific catalog operation. */
final class IndexQualificationAuthority implements AutoCloseable {
    private final MetaOrdinaryFixture fixture;
    private final ExecutionAnchorStore anchors;
    private final WorkerRegistry registry;
    private final OrdinaryQualification qualification;

    private IndexQualificationAuthority(MetaOrdinaryFixture fixture) {
        this.fixture = Objects.requireNonNull(fixture);
        this.anchors = fixture.anchors();
        this.registry = fixture.registry();
        this.qualification = new OrdinaryQualification() {
            @Override public org.pangrova.metadata.api.catalog.CatalogDescriptor deploy(
                    org.pangrova.metadata.api.catalog.CatalogDescriptor request) {
                return fixture.deploy(request);
            }
            @Override public org.pangrova.connector.api.metadata.SourceTableState define(ExecutionAnchor owner,
                    org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment,
                    org.pangrova.connector.api.metadata.SourceTableState empty) {
                return fixture.define(owner, deployment, empty);
            }
            @Override public void issue(ExecutionAnchor owner, org.pangrova.protocol.v2.TaskRequest task,
                    org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Original original) {
                fixture.issue(owner, task, original);
            }
            @Override public org.pangrova.common.file.ExactObjectRevision retain(
                    org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement proof) {
                return fixture.retain(proof);
            }
            @Override public void enroll(org.pangrova.coordination.api.membership.WorkerRegistrationIdentity worker) {
                fixture.enroll(worker);
            }
            @Override public void replaceWorker(
                    org.pangrova.coordination.api.membership.WorkerRegistrationIdentity previous) {
                fixture.replaceWorker(previous);
            }
            @Override public void joined(org.pangrova.protocol.v2.TaskRequest task) {
                fixture.joined(task);
            }
            @Override public org.pangrova.persistence.query.api.enums.WriteCommitState recordIntent(
                    org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
                return fixture.recordOrdinaryIntent(entry);
            }
            @Override public boolean publicationStarted(
                    org.pangrova.persistence.query.api.commit.WriteCommitEntry entry) {
                return fixture.ordinaryPublicationStarted(entry);
            }
        };
    }

    static IndexQualificationAuthority open(Path directory) throws Exception {
        return new IndexQualificationAuthority(MetaOrdinaryFixture.open(directory));
    }

    IndexQualificationAuthority successor(ExecutionAnchor previous) throws Exception {
        return new IndexQualificationAuthority(fixture.successor(previous));
    }

    ExecutionAnchorStore anchors() {
        return anchors;
    }

    WorkerRegistry registry() {
        return registry;
    }

    OrdinaryQualification ordinary() {
        return qualification;
    }

    ExecutionAnchor acquire(String execution, Duration lease) {
        return fixture.acquireQuery(execution, lease);
    }

    ManagedSourceCatalog select(ExecutionAnchor owner) {
        if (!owner.ownerId().equals(fixture.ownerId()) || !owner.ownerIncarnation().equals(fixture.incarnation())
                || !anchors.current(owner.executionId()).filter(owner::equals).isPresent()) {
            throw new IllegalStateException("Index qualification no longer owns the given execution");
        }
        return Objects.requireNonNull(fixture.catalog(owner));
    }

    @Override
    public void close() throws Exception {
        fixture.close();
    }
}
