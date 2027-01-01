package org.pangrova.coordinator.file.importing;

import org.pangrova.persistence.file.api.importing.enums.StageImportTerminal;
import org.pangrova.common.enums.StagePublicationMode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.lifecycle.AcceptedQueryControl;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class StageImportBaseVersionTest {
    @Test
    void firstChildBindingUsesCurrentBaseAfterCopyAndNeverRebasesAnAdmittedChild() {
        var user = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant"), Instant.EPOCH);
        var target = new StageImportJobStore.Destination("00000000-0000-0000-0000-000000000001",
                new StageImportRows.Target("catalog", "schema", "table", "file"),
                "physical", "catalog-incarnation", 1, 3);
        var submission = new StageImportJobStore.Submission(UUID.randomUUID(), "tenant", "alice", UUID.randomUUID(),
                Instant.EPOCH, "profile", UUID.randomUUID(), 1, target, "b".repeat(64), StagePublicationMode.GOVERNED_CONTENT,
                        StageSourceSelection.discoverCurrent(List.of("source.bin")));
        var source = new StageImportManifest.Source("source.bin", "version", "etag", 5);
        var manifest = submission.manifest(Instant.EPOCH, List.of(source));
        var receipt = new StageImportManifest.CopyReceipt(source.sha256(),
                new BlobObjectId(Sha256Digests.sha256Hex("tenant"), "c".repeat(64), 5),
                manifest.backendSha256(), "application/octet-stream");
        var verified = new StageImportManifest.VerifiedCopy(receipt, "pangrova-blob://v2/"
                + receipt.object().tenantScope() + "/" + "a".repeat(64) + "/" + receipt.object().checksum());
        var job = new StageImportJobStore.Job(submission, List.of(source), Optional.of(manifest), false, false,
                Optional.empty());
        var anchor = new ExecutionAnchor(submission.executionId(), "coordinator", "incarnation", 1,
                Instant.EPOCH, Instant.EPOCH.plusSeconds(600));
        var binding = new AtomicReference<StageImportStore.StageWriteIntent>();
        var baseCalls = new java.util.concurrent.atomic.AtomicInteger();
        var failedJob = new AtomicReference<StageImportJobStore.Job>();
        var jobs = port(StageImportJobStore.class, (proxy, method, args) -> switch (method.getName()) {
            case "runnable" -> List.of(submission.importId());
            case "owned" -> job;
            case "poll" -> job;
            case "allowChildSubmission" -> true;
            case "find" -> Optional.ofNullable(failedJob.get());
            default -> throw new AssertionError(method.getName());
        });
        var imports = port(StageImportStore.class, (proxy, method, args) -> switch (method.getName()) {
            case "seal" -> state(manifest, receipt, verified, binding.get());
            case "bindWrite" -> {
                var next = (StageImportStore.StageWriteIntent) args[2];
                var previous = binding.getAndSet(next);
                if (previous != null) assertThat(next).isEqualTo(previous);
                yield state(manifest, receipt, verified, next);
            }
            default -> throw new AssertionError(method.getName());
        });
        var ownership = port(StageImportJobService.Ownership.class, (proxy, method, args) -> switch (method.getName()) {
            case "acquire" -> Optional.of(anchor);
            default -> throw new AssertionError(method.getName());
        });
        var authority = port(StageImportJobService.Authority.class, (proxy, method, args) -> switch (method.getName()) {
            case "current" -> user;
            case "currentBaseVersion" -> baseCalls.incrementAndGet() == 1 ? 7L : 99L;
            default -> throw new AssertionError(method.getName());
        });
        var preparation = port(StageImportJobService.Preparation.class, (proxy, method, args) -> {
            if (!"recoverPredecessors".equals(method.getName())) throw new AssertionError(method.getName());
            return null;
        });
        var observed = new java.util.concurrent.atomic.AtomicInteger();
        var queries = port(AcceptedQueryControl.class, (proxy, method, args) -> {
            throw new AssertionError("An accepted child must never be resubmitted");
        });
        var writes = port(WriteCommitJournal.class, (proxy, method, args) -> {
            if (!"getReceipt".equals(method.getName())) throw new AssertionError(method.getName());
            assertThat(args[0]).isEqualTo(StageImportRows.childExecutionId(manifest.importId()));
            return Optional.empty();
        });
        var child = new StageImportChildWriter(queries, (tenant, childId, request) -> {
            assertThat(tenant).isEqualTo(manifest.tenantId());
            assertThat(childId).isEqualTo(StageImportRows.childExecutionId(manifest.importId()));
            assertThat(request.principal()).isEqualTo(manifest.principal());
            assertThat(request.idempotencyKeyDigest())
                    .isEqualTo(StageImportRows.idempotencyKeyDigest(manifest.importId()));
            var plan = StageImportRows.plan(manifest, List.of(verified), Set.of(source.sha256()), target.target());
            assertThat(request.requestFingerprint()).isEqualTo(StageImportRows.requestFingerprint(manifest, plan));
            observed.incrementAndGet();
            return Optional.of(QueryState.QUEUED);
        }, writes, () -> { throw new AssertionError("No new execution"); });
        try (var service = new StageImportJobService(new StageImportJobService.Dependencies(
                jobs, imports, ownership, authority, (s, path, actor) -> { throw new AssertionError(); },
                preparation, child), 1, StagePublicationMode.GOVERNED_CONTENT, null)) {
            assertThat(service.pollOnce()).isEqualTo(1);
            assertThat(binding.get().baseVersion()).isEqualTo(7);
            assertThat(service.pollOnce()).isEqualTo(1);
            assertThat(binding.get().baseVersion()).isEqualTo(7);
            assertThat(baseCalls).hasValue(1);
            assertThat(observed).hasValue(4);
            failedJob.set(new StageImportJobStore.Job(submission, List.of(source), Optional.of(manifest),
                    false, true, Optional.of(StageImportTerminal.ABORTED), new StageImportJobStore.ChildFailure("DML-0002")));
            var failed = service.describe(submission.importId(), "tenant", user);
            assertThat(failed.state()).isEqualTo("FAILED");
            assertThat(failed.failureCode()).isEqualTo("DML-0002");
        }
    }

    private static <T> T port(Class<T> type, java.lang.reflect.InvocationHandler handler) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static StageImportStore.State state(StageImportManifest manifest, StageImportManifest.CopyReceipt receipt,
            StageImportManifest.VerifiedCopy verified, StageImportStore.StageWriteIntent binding) {
        return new StageImportStore.State(manifest, List.of(receipt), List.of(verified),
                Set.of(receipt.sourceSha256()), Optional.ofNullable(binding), Optional.empty(), false);
    }
}
