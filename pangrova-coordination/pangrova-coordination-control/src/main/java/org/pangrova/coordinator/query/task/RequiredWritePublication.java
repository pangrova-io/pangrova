package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;

/** Commits through the connector's actual publication authority for a durable downstream consumer. */
final class RequiredWritePublication {
    private RequiredWritePublication() {}

    static CommittedWrite commit(WriteCommitJournal journal, ConnectorMetadata metadata, ConnectorSession session,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent, long currentToken, boolean required) {
        return commit(journal, metadata, session, handle, intent, currentToken, required, null);
    }

    static CommittedWrite commit(WriteCommitJournal journal, ConnectorMetadata metadata, ConnectorSession session,
            ConnectorOutputTableHandle handle, WriteCommitEntry intent, long currentToken, boolean required,
            Publication evidence) {
        var context = metadata.requiresPublicationClaim() ? journal.publicationContext(intent, currentToken)
                : intent.commitContext();
        if (evidence != null) context = context.withPublication(evidence);
        if (required && metadata instanceof DistributedWritePublicationMetadata publisher) {
            var publication = publisher.finishDistributedWriteWithPublication(
                    session, handle, intent.fragments(), context);
            var receipt = publication.finalization();
            if (receipt.outcome() != NativeWriteCommitOutcome.COMMITTED) {
                throw new IllegalStateException("Required write publication has not been confirmed");
            }
            journal.recordPublication(intent.queryId(), intent.commitFingerprint(), receipt);
            return publication.committed();
        }
        if (required && handle.nativeWriteAllocation().isEmpty()) {
            throw new UnsupportedOperationException("Connector cannot confirm the required write publication");
        }
        var committed = metadata.finishDistributedWrite(session, handle, intent.fragments(), context);
        if (required && journal.getEntry(intent.queryId()).orElseThrow().publication() == null) {
            throw new IllegalStateException("Required write commit lost its exact publication receipt");
        }
        return committed;
    }
}
