package org.pangrova.connector.paimon;

import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.paimon.write.PaimonSdkWriteFragment;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.InnerTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.InnerTableCommit;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.utils.SnapshotManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Finishes a distributed Paimon write: deserializes commit-message fragments
 * produced by workers, commits them through the SDK, and notifies the commit
 * listener about added and removed data files.
 */
final class PaimonDistributedWriteFinisher {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonDistributedWriteFinisher.class);

    private PaimonDistributedWriteFinisher() {}

    /** Callback used to notify commit listeners after a successful commit. */
    @FunctionalInterface
    interface CommitNotifier {
        void notify(String schemaName, String tableName, List<String> addedFiles,
                    List<String> removedFiles, String snapshotId, CommitEventType eventType,
                    String commitFingerprint);
    }

    /** Deserialized commit fragments with the commit event type they declare. */
    record DeserializedFragments(List<CommitMessage> messages, CommitEventType eventType) {}

    /** The committed rows and the exact snapshot that published them, when one was created. */
    record Published(CommittedWrite committed, Optional<Snapshot> snapshot) {}

    /** Publishes validated SDK messages and reuses the exact snapshot observed during preparation. */
    static CommittedWrite finish(FileStoreTable table, PaimonOutputTableHandle handle,
            DeserializedFragments parsed, DistributedWriteCommitContext context,
            Supplier<Optional<Snapshot>> existingPublication, CommitNotifier notifier) {
        return finishWithSnapshot(table, handle, parsed, context, existingPublication, notifier).committed();
    }

    static Published finishWithSnapshot(FileStoreTable table, PaimonOutputTableHandle handle,
            DeserializedFragments parsed, DistributedWriteCommitContext context,
            Supplier<Optional<Snapshot>> existingPublication, CommitNotifier notifier) {
        List<CommitMessage> allMessages = parsed.messages();
        CommitEventType eventType = parsed.eventType();
        if (allMessages.isEmpty() && eventType != CommitEventType.OVERWRITE
                && context.cdcSource() == null) {
            LOG.debug("event=paimon_distributed_write_empty schema={} table={}",
                    handle.schemaName(), handle.tableName());
            return new Published(CommittedWrite.of(eventType == CommitEventType.APPEND, 0),
                    existingPublication.get());
        }

        var existing = existingPublication.get();
        Snapshot publication = existing.isPresent() ? existing.orElseThrow()
                : commitMessages(table, handle, allMessages, eventType, context);
        long rowsWritten = notifyAfterCommit(
                publication, handle, allMessages, eventType, context.commitFingerprint(), notifier);
        // An append publishes the statement's rows; overwrite, delete and merge rewrite rows, so their
        // published file counts are not an affected count.
        return new Published(CommittedWrite.of(eventType == CommitEventType.APPEND, rowsWritten),
                Optional.of(publication));
    }

    static DeserializedFragments deserialize(
            List<byte[]> fragments, PaimonOutputTableHandle handle) {
        List<CommitMessage> allMessages = new ArrayList<>();
        CommitEventType eventType = null;
        for (byte[] fragment : fragments) {
            if (fragment == null || fragment.length == 0) {
                continue;
            }
            try {
                var decoded = PaimonSdkWriteFragment.decode(fragment, handle);
                if (eventType != null && eventType != decoded.eventType()) {
                    throw invalidFragment("Mixed Paimon write operations in one commit");
                }
                eventType = decoded.eventType();
                allMessages.addAll(decoded.messages());
            } catch (IOException | IllegalArgumentException e) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                        "Failed to deserialize Paimon commit messages", e);
            }
        }
        if (eventType == null) {
            throw invalidFragment("Paimon distributed commit has no typed fragments");
        }
        if ("MERGE".equals(handle.mode())) {
            if (eventType != CommitEventType.MERGE) {
                throw invalidFragment("Paimon CDC merge requires a MERGE fragment");
            }
        } else if (eventType != expectedEventType(handle.mode())) {
            throw invalidFragment("Paimon fragment operation differs from the bound write mode");
        }
        return new DeserializedFragments(allMessages, eventType);
    }

    private static CommitEventType expectedEventType(String mode) {
        return switch (mode) {
            case "INSERT" -> CommitEventType.APPEND;
            case "OVERWRITE" -> CommitEventType.OVERWRITE;
            case "DELETE" -> CommitEventType.DELETE;
            case "MERGE" -> CommitEventType.MERGE;
            default -> throw invalidFragment("Unsupported Paimon write mode");
        };
    }

    private static ConnectorException invalidFragment(String detail) {
        return new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR, detail);
    }

    private static Snapshot commitMessages(FileStoreTable freshTable, PaimonOutputTableHandle handle,
            List<CommitMessage> allMessages, CommitEventType eventType, DistributedWriteCommitContext context) {
        var snapshots = freshTable.snapshotManager();
        String commitUser = context.commitFingerprint();
        org.pangrova.connector.paimon.handle.PaimonTableHandleFactory.requireWriteDeclarationSupported(
                freshTable.options());
        validateReplayWindow(context, snapshots);
        InnerTable innerTable = requireCommitTable(freshTable, handle, eventType);
        if (!context.tryBeginPublication()) {
            return snapshots.latestSnapshotOfUser(commitUser).orElseThrow(() ->
                    new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                            "Paimon publication previously started without a confirmed snapshot"));
        }
        commitPrepared(innerTable, handle, allMessages, eventType, commitUser,
                context.cdcSource() != null && allMessages.isEmpty());
        var publication = snapshots.latestSnapshotOfUser(commitUser).orElseThrow(() ->
                new IllegalStateException("Paimon committed snapshot marker is absent after write completion"));
        LOG.info("event=paimon_distributed_write_committed schema={} table={} messageCount={}",
                handle.schemaName(), handle.tableName(), allMessages.size());
        return publication;
    }

    private static void validateReplayWindow(
            DistributedWriteCommitContext context,
            SnapshotManager snapshots) {
        if (context.baseSnapshotId() >= 0
                && !snapshots.snapshotExists(context.baseSnapshotId())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon base snapshot expired before commit replay; outcome is ambiguous");
        }
        if (context.baseSnapshotId() < 0) {
            Long earliest = snapshots.earliestSnapshotId();
            if (earliest != null && earliest > 1) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                        "Paimon initial snapshot history expired before commit replay");
            }
        }
    }

    private static InnerTable requireCommitTable(
            Table freshTable, PaimonOutputTableHandle handle, CommitEventType eventType) {
        Table commitTable = freshTable;
        if (eventType == CommitEventType.OVERWRITE) {
            // The SPI overwrite replaces all data selected by the handle, including
            // partitions with no surviving rows. SDK dynamic overwrite only replaces
            // partitions present in the new files and would leave deleted rows behind.
            commitTable = freshTable.copy(Map.of(
                    CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false"));
        }
        if (!(commitTable instanceof InnerTable innerTable)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Paimon table does not expose a replay-safe commit implementation");
        }
        return innerTable;
    }

    private static void commitPrepared(
            InnerTable innerTable, PaimonOutputTableHandle handle,
            List<CommitMessage> allMessages, CommitEventType eventType, String commitUser,
            boolean requireEmptyCdcMarker) {
        // The SDK owns conflict retry and snapshot idempotency state. Exceptions
        // escaping it can mean an atomic rename is still in flight; message
        // matching cannot prove failure or justify restarting the SDK commit.
        try (InnerTableCommit tableCommit = innerTable.newCommit(commitUser)) {
            if (eventType == CommitEventType.OVERWRITE) {
                tableCommit.withOverwrite(handle.overwritePartition());
            }
            if (requireEmptyCdcMarker) {
                // A fully traversed source interval may contain no visible rows. The
                // official SDK must still publish its exact durable commit-user marker.
                tableCommit.ignoreEmptyCommit(false).expireForEmptyCommit(false);
            }
            tableCommit.filterAndCommit(Map.of(0L, allMessages));
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                    "Failed to commit Paimon distributed write; reconcile its durable fingerprint before replay", e);
        }
    }

    /** Returns the rows the net published files carry; a commit that published none reports zero. */
    private static long notifyAfterCommit(Snapshot publication, PaimonOutputTableHandle handle,
                                          List<CommitMessage> allMessages,
                                          CommitEventType eventType, String commitFingerprint,
                                          CommitNotifier notifier) {
        // One SDK commit can publish an APPEND snapshot followed by a COMPACT
        // snapshot with the same identity. Report the net change at the final
        // publication, not transient append files retired by that compaction.
        Set<String> addedFiles = new LinkedHashSet<>();
        Set<String> removedFiles = new LinkedHashSet<>();
        Map<String, Long> addedRows = new LinkedHashMap<>();
        for (CommitMessage msg : allMessages) {
            if (msg instanceof CommitMessageImpl impl) {
                DataIncrement increment = impl.newFilesIncrement();
                accumulateFileDelta(increment.newFiles(), increment.deletedFiles(),
                        addedFiles, removedFiles, addedRows);
            }
        }
        for (CommitMessage msg : allMessages) {
            if (msg instanceof CommitMessageImpl impl) {
                var increment = impl.compactIncrement();
                accumulateFileDelta(increment.compactAfter(), increment.compactBefore(),
                        addedFiles, removedFiles, addedRows);
            }
        }

        String snapshotId = String.valueOf(publication.id());
        notifier.notify(handle.schemaName(), handle.tableName(),
                List.copyOf(addedFiles), List.copyOf(removedFiles), snapshotId, eventType, commitFingerprint);
        return addedRows.values().stream().mapToLong(Long::longValue).sum();
    }

    private static void accumulateFileDelta(List<DataFileMeta> additions, List<DataFileMeta> removals,
            Set<String> addedFiles, Set<String> removedFiles, Map<String, Long> addedRows) {
        for (DataFileMeta file : removals) {
            if (!addedFiles.remove(file.fileName())) {
                removedFiles.add(file.fileName());
            }
            addedRows.remove(file.fileName());
        }
        for (DataFileMeta file : additions) {
            if (!removedFiles.remove(file.fileName())) {
                addedFiles.add(file.fileName());
                addedRows.put(file.fileName(), file.rowCount());
            }
        }
    }
}
