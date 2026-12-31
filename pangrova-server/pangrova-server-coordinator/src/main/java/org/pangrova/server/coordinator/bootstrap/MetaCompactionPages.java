package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.CompactionPageClient;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.CompactionPageClient.Page;
import org.pangrova.metastore.client.CompactionPageClient.Stage;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Preserves original maintenance plans before dispatch. Only the issuing owner can advance the cursor. */
record MetaCompactionPages(CoordinatorMetaRuntime runtime, TaskWindowObjects windows, MetaSourceObjects objects,
        Path admission, ReceiptReader reader, IcebergCompactionObservation observation)
        implements CompactionPageAuthority {
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final Duration CALL = Duration.ofSeconds(5);

    @FunctionalInterface
    interface ReceiptReader {
        Optional<CompactionStage.Receipt> receipt(CompactionWindow group, UUID attempt);
    }

    record StageEvidence(long sequence, long timestampMs, ExactObjectRevision stage, String digest) {}

    private static Key key(CompactionWindow group) {
        return new Key(group.tableId(), group.runId(), group.epoch(), group.pageOrdinal());
    }

    static Key key(CompactionPlanPage.Cursor cursor) {
        var run = cursor.plan().run();
        return new Key(run.tableId(), run.runId(), run.epoch(), cursor.ordinal());
    }

    static String position(CompactionPlanPage.Cursor cursor) {
        return Sha256Digests.sha256Hex(cursor.plan().identity().admissionSha256() + "/"
                + cursor.ordinal() + "/" + cursor.token().orElse(""));
    }

    void recordStage(CompactionWindow group, UUID attempt, long seq, long timestampMs,
            ExactObjectRevision stage, String digest, org.pangrova.connector.api.compaction.CompactionStage.Attempt elected,
            int reportedOutputs) {
        var call = new Call();
        var key = key(group);
        var row = new Stage(group.groupOrdinal(), attempt, seq, timestampMs, new ObjectRef(stage, digest));
        if ("PAIMON".equals(elected.plan().table().format())){
            if(!elected.attemptId().equals(attempt)||elected.group().ordinal()!=group.groupOrdinal())throw new SecurityException("Foreign Paimon stage counter");
            call.client.reportPaimon(call.owner(key),key,row,elected.group().inputInventorySha256(),elected.group().inputFiles(),reportedOutputs,
                    call.deadline,call.workflow);
        }else call.client.report(call.owner(key), key, row, call.deadline, call.workflow);
    }

    Optional<StageEvidence> stage(CompactionWindow group, UUID attempt) {
        var call = new Call();
        return call.client.stage(key(group), group.groupOrdinal(), attempt, call.deadline, call.workflow)
                .map(row -> new StageEvidence(row.sequence(), row.timestampMs(), row.original().revision(),
                        row.original().contentSha256()));
    }

    /** Read only the original already settled positive first page; expiry alone authorizes nothing. */
    Optional<Issued> firstSettled(org.pangrova.connector.api.metadata.ConnectorMaintenanceRun run) {
        var call = new Call();
        var key = new Key(run.tableId(), run.runId(), run.epoch(), 0);
        return call.page(key).filter(row -> row.settlement().isPresent() && !row.attempts().isEmpty()).map(row -> {
            var first = call.original(row);
            if (!first.page().cursor().plan().run().equals(run) || first.page().cursor().ordinal() != 0) {
                throw new SecurityException("Compaction first page differs from the original run");
            }
            return first;
        });
    }

    /** No completed-stage accessor until the exact sealed prefix has been issued and its original final Worker drained. */
    void requireAllPaimonDrains(ConnectorMaintenanceRun run) {
        var call=new Call();var first=new Key(run.tableId(),run.runId(),run.epoch(),0);
        var prefix=call.client.prefix(first,call.deadline,call.workflow).orElseThrow();
        if(prefix.next().isPresent()||prefix.count()!=prefix.issued())throw new IllegalStateException("Paimon requires a sealed and drained page chain");
        var last=new Key(first.table(),first.run(),first.epoch(),prefix.lastOrdinal());
        var page=call.page(last).orElseThrow();
        if(!prefix.plan().equals(page.plan())||page.settlement().isEmpty()||page.next().isPresent()||page.attempts().isEmpty()
                || Math.addExact(page.key().ordinal(),page.attempts().size())!=prefix.nextOrdinal()){
            throw new IllegalStateException("Paimon requires a sealed and drained page chain");
        }
    }

    CompactionPlan originalPlan(ConnectorMaintenanceRun run, MetaCompactionObjectSession.Recovery recovery) {
        var key = new Key(run.tableId(), run.runId(), run.epoch(), 0);
        var call = new Call();
        var page = call.page(key).orElseThrow(() -> new IllegalStateException("Missing first compaction page"));
        var original = call.original(page);
        var plan = original.page().cursor().plan();
        if (!run.equals(plan.run())) throw new IllegalStateException("Original compaction run changed");
        while (original.page().next().isPresent()) {
            recovery.checkpoint().run();
            if (page.settlement().isEmpty()) throw new IllegalStateException("Unsettled non-terminal page");
            var cursor = original.page().next().orElseThrow();
            call = new Call();
            page = call.page(key(cursor)).orElseThrow(() -> new IllegalStateException("Unissued continuation"));
            original = call.readIssued(cursor, page);
        }
        if (page.settlement().isEmpty()) {
            recovery.checkpoint().run();
            var evidence = receipts(page, Optional.empty());
            new State(original, Optional.of(evidence.receipts()));
            var commit = new Call();
            var owner = MetaQueryOwner.from(runtime).requireOwner(recovery.claim(), run.runId().toString(),
                    commit.deadline);
            commit.client.settle(owner, page, evidence.digest(), Optional.of(recovery.successor()), commit.deadline,
                    commit.workflow);
        }
        return plan;
    }

    @Override
    public Optional<State> load(CompactionPlanPage.Cursor cursor) {
        var call = new Call();
        return call.page(key(cursor)).map(row -> call.read(cursor, row));
    }

    @Override
    public List<State> loadWindow(CompactionPlanPage.Cursor first, int maxPages) {
        int limit = CompactionPageAuthority.windowPageLimit(first, maxPages);
        var result = new ArrayList<State>(limit);
        var cursor = Optional.of(first);
        while (cursor.isPresent() && result.size() < limit) {
            var page = load(cursor.orElseThrow());
            if (page.isEmpty()) break;
            var current = page.orElseThrow();
            result.add(current);
            if (current.settled().isEmpty()) break;
            cursor = current.issued().page().next();
        }
        return List.copyOf(result);
    }

    @Override public Optional<PlanPreparation> planPreparation(CompactionPlan plan) {
        if (!"PAIMON".equals(plan.table().format())) return Optional.empty();
        var first = key(CompactionPlanPage.Cursor.start(plan));
        return Optional.of(new PlanPreparation() {
            @Override public boolean sealed() {
                var call = new Call();
                return call.client.prefix(first,call.deadline,call.workflow).map(prefix -> {
                    if (!prefix.plan().equals(plan.identity().admissionSha256())) throw new SecurityException("Paimon prefix changed");
                    return prefix.next().isEmpty();
                }).orElse(false);
            }

            @Override public void append(CompactionPlanPage page) {
                if (!plan.equals(page.cursor().plan())) throw new SecurityException("Paimon metadata plan changed");
                var call = new Call();
                var k = key(page.cursor());
                var bytes = CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8);
                var previous = call.client.prepared(k,call.deadline,call.workflow);
                if (previous.isPresent()) {
                    verifyPrepared(page,previous.orElseThrow(),bytes);
                    return;
                }
                var owner = call.owner(k);
                var object = call.put(k,bytes);
                var value = new CompactionPageClient.Prepared(k,plan.identity().admissionSha256(),position(page.cursor()),
                        page.next().map(MetaCompactionPages::position),page.groups().stream().map(CompactionPlan.Group::inputInventorySha256).toList(),object);
                call.client.prepare(owner,value,call.deadline,call.workflow);
            }

            @Override public CompactionPlanPage page(CompactionPlanPage.Cursor cursor) {
                if (!cursor.plan().equals(plan) || !sealed()) throw new SecurityException("Unsealed Paimon preparation");
                var call = new Call();
                var saved = call.client.prepared(key(cursor),call.deadline,call.workflow).orElseThrow();
                try {
                    var bytes = objects.read(saved.original().revision(), saved.original().contentSha256(), MAX_BYTES,
                            call.workflow,() -> runtime.requireExistingExecutionLease(call.workflow));
                    var page = CompactionPlanPageCodec.fromJson(new String(bytes,StandardCharsets.UTF_8));
                    if (!cursor.equals(page.cursor()) || !Arrays.equals(bytes,CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8))) {
                        throw new SecurityException("Paimon prepared plan differs from the requested original");
                    }
                    verifyPrepared(page,saved,bytes);
                    return page;
                } catch(IOException failure) {throw new IllegalStateException("Could not read the exact prepared Paimon plan",failure);}
            }
        });
    }

    private static void verifyPrepared(CompactionPlanPage page, CompactionPageClient.Prepared saved, byte[] original) {
        if (!key(page.cursor()).equals(saved.key()) || !page.cursor().plan().identity().admissionSha256().equals(saved.plan())
                || !position(page.cursor()).equals(saved.cursor()) || !page.next().map(MetaCompactionPages::position).equals(saved.next())
                || !page.groups().stream().map(CompactionPlan.Group::inputInventorySha256).toList().equals(saved.inventories())
                || !Sha256Digests.sha256Hex(original).equals(saved.original().contentSha256())) {
            throw new SecurityException("Prepared Paimon page changed");
        }
    }

    @Override
    public State issue(CompactionPlanPage page) {
        var key = key(page.cursor());
        var call = new Call();
        var owner = call.owner(key);
        var prior = call.page(key);
        if (prior.isPresent()) {
            var saved = prior.orElseThrow();
            var state = call.read(page.cursor(), saved);
            if (!state.issued().page().equals(page)) throw new IllegalStateException("Compaction page changed");
            var row = new Page(key, saved.plan(), saved.cursor(), saved.next(), saved.attempts(),
                    saved.inventories(), saved.original(), Optional.empty());
            call.client.issue(owner, row, call.deadline, call.workflow);
            return state;
        }
        var raw = CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8);
        ObjectRef saved;
        if ("PAIMON".equals(page.cursor().plan().table().format())) {
            var prepared = call.client.prepared(key,call.deadline,call.workflow).orElseThrow();
            verifyPrepared(page,prepared,raw);
            saved = prepared.original();
        } else saved = call.put(key,raw);
        var row = new Page(key, page.cursor().plan().identity().admissionSha256(), position(page.cursor()),
                page.next().map(MetaCompactionPages::position),
                page.groups().stream().map(group -> UUID.randomUUID()).toList(),
                page.groups().stream().map(group -> group.inputInventorySha256()).toList(), saved, Optional.empty());
        call.client.issue(owner, row, call.deadline, call.workflow);
        return new State(issued(page, row), Optional.empty());
    }

    static Issued issued(CompactionPlanPage page, Page row) {
        var plan = page.cursor().plan();
        if (!row.key().equals(key(page.cursor())) || !row.plan().equals(plan.identity().admissionSha256())
                || !row.cursor().equals(position(page.cursor())) || row.attempts().size() != page.groups().size()
                || !row.inventories().equals(page.groups().stream().map(group -> group.inputInventorySha256()).toList())
                || !row.next().equals(page.next().map(MetaCompactionPages::position))) {
            throw new IllegalStateException("Original compaction coordinates changed");
        }
        var attempts = new ArrayList<CompactionStage.Attempt>(row.attempts().size());
        for (int i = 0; i < page.groups().size(); i++) {
            attempts.add(CompactionPlanPageCodec.reconstructAttempt(plan, page.groups().get(i), row.attempts().get(i)));
        }
        return new Issued(page, attempts);
    }

    private record Evidence(String digest, List<CompactionStage.Receipt> receipts) {}

    private Evidence receipts(Page row, Optional<String> expected) {
        var digest = Sha256Digests.sha256();
        var hex = HexFormat.of();
        digest.update(hex.parseHex(row.original().contentSha256()));
        var receipts = new ArrayList<CompactionStage.Receipt>(row.attempts().size());
        var key = row.key();
        for (int i = 0; i < row.attempts().size(); i++) {
            var group = new CompactionWindow(key.table(), key.run(), key.epoch(), key.ordinal(), key.ordinal() + i);
            var attempt = row.attempts().get(i);
            receipts.add(reader.receipt(group, attempt)
                    .orElseThrow(() -> new IllegalStateException("Missing original compaction drain")));
            var stage = stage(group, attempt)
                    .orElseThrow(() -> new IllegalStateException("Missing original compaction stage"));
            digest.update(hex.parseHex(stage.digest()));
        }
        var actual = hex.formatHex(digest.digest());
        if (expected.isPresent() && !actual.equals(expected.orElseThrow())) {
            throw new IllegalStateException("Compaction settlement differs from durable evidence");
        }
        return new Evidence(actual, List.copyOf(receipts));
    }

    @Override
    public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> supplied) {
        var cursor = issued.page().cursor();
        var call = new Call();
        var key = key(cursor);
        var row = call.page(key).orElseThrow(() -> new IllegalStateException("Missing issued compaction page"));
        var original = call.readIssued(cursor, row);
        if (!original.equals(issued)) throw new IllegalStateException("Compaction issuance changed");
        var evidence = receipts(row, row.settlement());
        var state = new State(original, Optional.of(supplied));
        if (!state.settled().orElseThrow().equals(evidence.receipts())) {
            throw new IllegalStateException("Compaction settlement changed the original receipts");
        }
        observation.beforeSettlement(key.table(), key.run(), cursor.plan().run().epoch(),
                cursor.ordinal(), row.attempts().toString());
        var commit = new Call();
        commit.client.settle(commit.owner(key), row, evidence.digest(), commit.deadline, commit.workflow);
        return state;
    }

    private final class Call {
        private final java.time.Instant deadline = MetaCallDeadline.absoluteAfter(CALL);
        private final MetaCallDeadline workflow = MetaCallDeadline.start(deadline, CALL);
        private final CompactionPageClient client = runtime.compactionPage();

        private DdlOwner owner(Key key) {
            var execution = key.run().toString();
            var anchor = runtime.currentReadOwner(execution, deadline, workflow);
            return MetaQueryOwner.from(runtime).requireOwner(anchor, execution, deadline);
        }

        private Optional<Page> page(Key key) {
            runtime.requireExistingExecutionLease(workflow);
            return client.page(key, deadline, workflow);
        }

        private ObjectRef put(Key key, byte[] raw) {
            try {
                var custody = TaskWindowCustody.begin(admission, runtime.currentProcessFence().getIdentity()
                        .getIncarnation(), "compaction/" + key.run() + "/" + key.ordinal() + "/page");
                var saved = windows.put(custody, "table-maintenance/" + key.table(), key.run().toString(),
                        TaskWindowObjects.Purpose.PAGE, raw, workflow, () -> runtime.requireConfirmedReady(workflow));
                return new ObjectRef(saved.revision(), saved.sha256());
            } catch (IOException failure) {
                throw new IllegalStateException("Could not preserve the original compaction page", failure);
            }
        }

        private Issued readIssued(CompactionPlanPage.Cursor cursor, Page row) {
            var original = original(row);
            if (!cursor.equals(original.page().cursor())) throw new IllegalStateException("Original cursor changed");
            return original;
        }

        private Issued original(Page row) {
            try {
                var bytes = objects.read(row.original().revision(), row.original().contentSha256(), MAX_BYTES,
                        workflow, () -> runtime.requireExistingExecutionLease(workflow));
                var page = CompactionPlanPageCodec.fromJson(new String(bytes, StandardCharsets.UTF_8));
                var canonical = CompactionPlanPageCodec.toJson(page).getBytes(StandardCharsets.UTF_8);
                if (!Arrays.equals(bytes, canonical)) {
                    throw new IllegalStateException("Compaction original page or cursor changed");
                }
                return issued(page, row);
            } catch (IOException failure) {
                throw new IllegalStateException("Could not verify the original compaction page", failure);
            }
        }

        private State read(CompactionPlanPage.Cursor cursor, Page row) {
            var original = readIssued(cursor, row);
            return new State(original, row.settlement().map(digest -> receipts(row, Optional.of(digest)).receipts()));
        }
    }
}
