package org.pangrova.persistence.query.memory.transaction;

import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.commit.WriteCommitReceipt;
import org.pangrova.common.file.CopyFilePublication;
import org.pangrova.connector.api.commit.NativeWriteFinalization;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory write commit journal for single-node or non-HA deployments.
 *
 * <p>Provides idempotency within a single JVM lifetime but does not survive
 * process restarts. Use the JDBC backend
 * for crash-recovery durability.</p>
 */
public final class InMemoryWriteCommitJournal implements WriteCommitJournal {

    private final ConcurrentHashMap<String, WriteCommitEntry> entries = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, WriteCommitReceipt> receipts = new ConcurrentHashMap<>();

    private record StreamGeneration(String tenantId, String streamId, String sourceEpoch) {}

    private final ConcurrentHashMap<StreamGeneration, StreamCommits> committed = new ConcurrentHashMap<>();

    private static final class StreamCommits {
        private final java.util.ArrayList<CdcWriteCheckpoint> ordered = new java.util.ArrayList<>();
        private final java.util.Map<String, Integer> positions = new java.util.HashMap<>();

        private int latestEvent = -1;

        synchronized void append(CdcWriteCheckpoint checkpoint) {
            if (!checkpoint.provenEmptyEvents()) latestEvent = ordered.size();
            positions.put(checkpoint.queryId(), ordered.size());
            ordered.add(checkpoint);
        }

        synchronized Optional<CdcWriteCheckpoint> head() {
            return ordered.isEmpty() ? Optional.empty() : Optional.of(ordered.get(ordered.size() - 1));
        }

        synchronized List<CdcWriteCheckpoint> eventHead() {
            return latestEvent < 0 ? List.of() : interval(latestEvent, ordered.size() - 1);
        }

        synchronized List<CdcWriteCheckpoint> range(Optional<String> first, String last) {
            int start = first.map(key -> positions.getOrDefault(key, -1)).orElse(0);
            int end = positions.getOrDefault(last, -1);
            return interval(start, end);
        }

        private List<CdcWriteCheckpoint> interval(int start, int end) {
            if (start < 0 || end < start) return List.of();
            if (end - start >= MAX_CDC_HISTORY_BATCHES) {
                throw new IllegalArgumentException("CDC history range exceeds its batch bound");
            }
            return List.copyOf(ordered.subList(start, end + 1));
        }
    }

    private final java.util.Set<String> acknowledged = ConcurrentHashMap.newKeySet();
    private final java.util.Set<String> publicationStarts = ConcurrentHashMap.newKeySet();

    @Override
    public boolean requiresPublication(WriteCommitEntry intent) {
        java.util.Objects.requireNonNull(intent, "intent");
        return false; // This journal cannot register a durable downstream publication consumer.
    }

    @Override
    public WriteCommitState recordIntent(WriteCommitEntry entry) {
        requireSynchronousWrite(entry);
        java.util.Objects.requireNonNull(entry, "entry");
        if (entry.state() != WriteCommitState.PENDING) {
            throw new IllegalArgumentException("Only PENDING write intents may be recorded");
        }
        if (entry.copyFile() != null) {
            throw new IllegalStateException("COPY requires a durable PostgreSQL write journal");
        }
        var redo = entries.compute(entry.queryId(), (ignored, existing) -> {
            if (existing == null) {
                var receipt = receipts.get(entry.queryId());
                if (receipt == null) {
                    return entry;
                }
                requireAdmittedIdentity(entry, receipt.commitFingerprint(), receipt.state());
                return null;
            }
            requireAdmittedIdentity(entry, existing.commitFingerprint(), existing.state());
            return existing;
        });
        return redo == null ? WriteCommitState.COMMITTED : redo.state();
    }

    private static void requireAdmittedIdentity(WriteCommitEntry entry, String fingerprint, WriteCommitState state) {
        if (!entry.commitFingerprint().equals(fingerprint) || state == WriteCommitState.ABORTED) {
            throw new IllegalStateException("Conflicting write commit intent for queryId=" + entry.queryId());
        }
    }

    @Override
    public void markCommitted(String queryId) {
        entries.compute(queryId, (key, existing) -> {
            if (existing == null) {
                if (isCommitted(queryId)) return null;
                throw new IllegalStateException("Cannot commit a missing write intent: " + queryId);
            }
            if (existing.state() == WriteCommitState.ABORTED) {
                throw new IllegalStateException("Cannot commit an aborted write intent: " + queryId);
            }
            var committedEntry = existing.state() == WriteCommitState.COMMITTED ? existing
                    : existing.withState(WriteCommitState.COMMITTED, System.currentTimeMillis());
            retainReceipt(committedEntry);
            return committedEntry;
        });
    }

    @Override
    public boolean recordTerminalOutcome(WriteCommitEntry intent, long token, WriteCommitState outcome) {
        if (outcome == WriteCommitState.PENDING) {
            throw new IllegalArgumentException("Expected a terminal write outcome");
        }
        // A process-local journal has no durable anchor. Its caller validates local ownership.
        entries.compute(intent.queryId(), (id, existing) -> {
            if (existing == null) {
                var receipt = receipts.get(id);
                if (receipt != null && receipt.commitFingerprint().equals(intent.commitFingerprint())
                        && receipt.state() == outcome) {
                    return null;
                }
                throw new IllegalStateException("Missing terminal write identity: " + id);
            }
            if (!existing.commitFingerprint().equals(intent.commitFingerprint())
                    || existing.state() != WriteCommitState.PENDING && existing.state() != outcome
                    || outcome == WriteCommitState.ABORTED && existing.publication() != null) {
                throw new IllegalStateException("Conflicting terminal write outcome: " + id);
            }
            var terminal = existing.state() == outcome
                    ? existing : existing.withState(outcome, System.currentTimeMillis());
            retainReceipt(terminal);
            return terminal;
        });
        return true;
    }

    @Override
    public boolean tryBeginPublication(WriteCommitEntry intent, long token) {
        var started = new java.util.concurrent.atomic.AtomicBoolean();
        entries.compute(intent.queryId(), (key, existing) -> {
            requirePublicationIdentity(intent, existing);
            if (existing.state() != WriteCommitState.PENDING) {
                throw new IllegalStateException("Write publication gate requires a pending intent: " + key);
            }
            started.set(existing.publication() == null && publicationStarts.add(intent.commitFingerprint()));
            return existing;
        });
        return started.get();
    }

    @Override
    public boolean abortBeforePublication(WriteCommitEntry intent, long token) {
        var barrier = entries.compute(intent.queryId(), (key, existing) -> {
            requirePublicationIdentity(intent, existing);
            if (publicationStarts.contains(intent.commitFingerprint()) || existing.publication() != null
                    || existing.state() == WriteCommitState.COMMITTED) {
                return existing;
            }
            var aborted = existing.state() == WriteCommitState.ABORTED ? existing
                    : existing.withState(WriteCommitState.ABORTED, System.currentTimeMillis());
            retainReceipt(aborted);
            return aborted;
        });
        return barrier.state() == WriteCommitState.ABORTED && !publicationStarts.contains(intent.commitFingerprint());
    }

    private static void requirePublicationIdentity(WriteCommitEntry intent, WriteCommitEntry existing) {
        if (existing == null || !intent.commitFingerprint().equals(existing.commitFingerprint())) {
            throw new IllegalStateException("Write publication gate has no exact intent " + intent.queryId());
        }
    }

    @Override
    public void recordPublication(String queryId, String fingerprint, NativeWriteFinalization publication) {
        entries.compute(queryId, (ignored, existing) -> {
            if (existing == null || !existing.commitFingerprint().equals(fingerprint)) {
                throw new IllegalStateException("Publication does not match a durable write intent");
            }
            if (existing.state() == WriteCommitState.COMMITTED && existing.publication() == null) {
                throw new IllegalStateException("Cannot add publication evidence after catalog commit");
            }
            return existing.withPublication(publication);
        });
    }

    @Override
    public void recordCopyFilePublication(WriteCommitEntry entry, CopyFilePublication publication) {
        throw new IllegalStateException("COPY requires a durable PostgreSQL publication store");
    }

    @Override
    public Optional<CopyFilePublication> findCopyFilePublication(WriteCommitEntry entry) {
        throw new IllegalStateException("COPY requires a durable PostgreSQL publication store");
    }

    @Override
    public boolean isCommitted(String queryId) {
        return getReceipt(queryId).filter(receipt -> receipt.state() == WriteCommitState.COMMITTED).isPresent();
    }

    @Override
    public Optional<WriteCommitReceipt> getReceipt(String queryId) {
        return Optional.ofNullable(receipts.get(queryId));
    }

    private void retainReceipt(WriteCommitEntry entry) {
        var receipt = new WriteCommitReceipt(entry.queryId(), entry.tenantId(),
                entry.catalogName(), entry.tableName(), entry.writeMode(), entry.baseSnapshotId(),
                entry.commitFingerprint(), entry.state(), entry.timestampMs(), entry.copyFile() != null,
                entry.cdcSource() != null, entry.cdcSource(), entry.publication());
        var source = entry.cdcSource();
        if (entry.state() != WriteCommitState.COMMITTED || source == null) {
            receipts.putIfAbsent(entry.queryId(), receipt);
            return;
        }
        var stream = new StreamGeneration(entry.tenantId(), source.streamId(), source.sourceEpoch());
        // Publish in per-stream commit order. Replaying a previous receipt must never rewind the head.
        committed.compute(stream, (key, current) -> {
            if (receipts.putIfAbsent(entry.queryId(), receipt) != null) return current;
            var history = current == null ? new StreamCommits() : current;
            history.append(new CdcWriteCheckpoint(entry.queryId(), entry.commitFingerprint(), entry.state(), source));
            return history;
        });
    }

    @Override
    public Optional<WriteCommitEntry> getEntry(String queryId) {
        return Optional.ofNullable(entries.get(queryId));
    }

    @Override
    public Optional<CdcWriteCheckpoint> findCdcCheckpoint(String tenantId, String streamId, String sourceEpoch) {
        var pending = entries.values().stream()
                .filter(entry -> entry.state() == WriteCommitState.PENDING && entry.cdcSource() != null
                        && entry.tenantId().equals(tenantId) && entry.cdcSource().streamId().equals(streamId)
                        && entry.cdcSource().sourceEpoch().equals(sourceEpoch))
                .max(java.util.Comparator.comparingLong(WriteCommitEntry::timestampMs)
                        .thenComparing(WriteCommitEntry::queryId))
                .map(entry -> new CdcWriteCheckpoint(
                        entry.queryId(), entry.commitFingerprint(), entry.state(), entry.cdcSource()));
        return pending.or(() -> findCommittedCdcCheckpoint(tenantId, streamId, sourceEpoch));
    }

    @Override
    public Optional<CdcWriteCheckpoint> findCommittedCdcCheckpoint(
            String tenantId, String streamId, String sourceEpoch) {
        var history = committed.get(new StreamGeneration(tenantId, streamId, sourceEpoch));
        return history == null ? Optional.empty() : history.head();
    }

    @Override
    public Optional<CdcEventProgress> committedCdcEventProgress(String tenantId, String streamId, String sourceEpoch) {
        // This journal has no managed publication or original object transfer evidence.
        return Optional.empty();
    }

    @Override
    public List<CdcWriteCheckpoint> committedCdcEventHead(String tenantId, String streamId, String sourceEpoch) {
        var history = committed.get(new StreamGeneration(tenantId, streamId, sourceEpoch));
        return history == null ? List.of() : history.eventHead();
    }

    @Override
    public List<CdcWriteCheckpoint> committedCdcRange(String tenantId, String streamId, String sourceEpoch,
            Optional<String> firstExecutionId, String lastExecutionId) {
        var history = committed.get(new StreamGeneration(tenantId, streamId, sourceEpoch));
        return history == null ? List.of() : history.range(firstExecutionId, lastExecutionId);
    }

    @Override
    public Optional<WriteCommitEntry> findByFingerprint(String fingerprint) {
        return entries.values().stream().filter(entry -> entry.commitFingerprint().equals(fingerprint)).findFirst();
    }

    @Override
    public boolean isDeferredWorkAcknowledged(String fingerprint) {
        var entry = findByFingerprint(fingerprint).orElseThrow(() ->
                new IllegalStateException("Deferred status requires its exact COMMITTED write anchor"));
        if (entry.state() != WriteCommitState.COMMITTED) {
            throw new IllegalStateException("Deferred status requires a committed write");
        }
        return acknowledged.contains(fingerprint);
    }

    private static boolean requireSynchronousWrite(WriteCommitEntry entry) {
        boolean synchronous = org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec
                .requireCompletedSynchronousWriteIfPresent(entry.authorizationReceipt(), entry.queryId(),
                        entry.fragments());
        if (synchronous && (!"INSERT".equals(entry.writeMode()) || entry.copyFile() != null
                || entry.cdcSource() != null)) {
            throw new IllegalArgumentException("Synchronous generated write requires its original ordinary INSERT");
        }
        return synchronous;
    }

    @Override
    public void acknowledgeSynchronousGeneratedWrite(String fingerprint) {
        var entry = findByFingerprint(fingerprint).orElseThrow(() ->
                new IllegalStateException("Synchronous acknowledgement needs its original committed intent"));
        if (entry.state() != WriteCommitState.COMMITTED || !requireSynchronousWrite(entry)) {
            throw new IllegalStateException("Synchronous acknowledgement needs a COMMITTED Native output proof");
        }
        acknowledged.add(fingerprint);
    }

    @Override
    public void acknowledgeNoDeferredWork(String fingerprint) {
        var entry = findByFingerprint(fingerprint).orElseThrow(() ->
                new IllegalStateException("Deferred work requires its original committed intent"));
        if (entry.state() != WriteCommitState.COMMITTED
                || entry.authorizationReceipt().declaration().hasGeneratedColumns()) {
            throw new IllegalStateException("No-work acknowledgement requires a COMMITTED absence declaration");
        }
        acknowledged.add(fingerprint);
    }

    @Override
    public List<WriteCommitEntry> replayPendingEntries(
            java.util.Set<String> executionIds) {
        return entries.values().stream()
                .filter(e -> executionIds.contains(e.queryId()))
                .filter(e -> e.state() == WriteCommitState.PENDING)
                .sorted((a, b) -> Long.compare(a.timestampMs(), b.timestampMs()))
                .toList();
    }

    @Override
    public void markAborted(String queryId, String fingerprint) {
        java.util.Objects.requireNonNull(queryId, "queryId");
        java.util.Objects.requireNonNull(fingerprint, "fingerprint");
        entries.compute(queryId, (id, entry) -> {
            if (entry == null || entry.state() == WriteCommitState.COMMITTED
                    || !entry.commitFingerprint().equals(fingerprint) || entry.publication() != null) {
                throw new IllegalStateException("Abort does not match an exact unpublished pending or aborted intent");
            }
            var aborted = entry.state() == WriteCommitState.ABORTED ? entry
                    : entry.withState(WriteCommitState.ABORTED, System.currentTimeMillis());
            retainReceipt(aborted);
            return aborted;
        });
    }

    @Override
    public void purge(String queryId) {
        entries.computeIfPresent(queryId, (id, entry) -> {
            if (entry.state() == WriteCommitState.COMMITTED && acknowledged.remove(entry.commitFingerprint())) {
                publicationStarts.remove(entry.commitFingerprint());
                return null;
            }
            return entry;
        });
    }
}
