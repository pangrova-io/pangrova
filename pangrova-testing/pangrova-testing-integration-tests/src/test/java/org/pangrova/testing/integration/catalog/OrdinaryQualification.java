package org.pangrova.testing.integration.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.v2.TaskRequest;

/** The query host retains the original accepted task, its exact Worker slots and the write intent. */
interface OrdinaryQualification {
    CatalogDescriptor deploy(CatalogDescriptor request);
    SourceTableState define(ExecutionAnchor owner, SourceCatalogDeployment deployment, SourceTableState empty);
    void issue(ExecutionAnchor owner, TaskRequest task, LanceOrdinaryFileAuthority.Original original);
    ExactObjectRevision retain(LanceOrdinaryAcknowledgement proof);
    void enroll(org.pangrova.coordination.api.membership.WorkerRegistrationIdentity worker);
    void replaceWorker(org.pangrova.coordination.api.membership.WorkerRegistrationIdentity previous);
    void joined(TaskRequest task);
    WriteCommitState recordIntent(WriteCommitEntry entry);
    boolean publicationStarted(WriteCommitEntry entry);
}
