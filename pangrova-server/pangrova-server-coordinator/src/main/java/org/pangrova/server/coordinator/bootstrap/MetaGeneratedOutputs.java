package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.metastore.client.GeneratedAppendManifest;
import org.pangrova.metastore.client.GeneratedPublicationClient;
import org.pangrova.metastore.client.GeneratedWorkReader;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceObjectTransfer;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Publishes the exact append's ordered native build cohort; unknown original PUT outcomes are never guessed. */
final class MetaGeneratedOutputs {
    private static final int LIMIT = 1024 * 1024;
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final Supplier<MetaSourceObjects> objects;

    MetaGeneratedOutputs(Supplier<CoordinatorMetaRuntime> runtime, Supplier<MetaSourceObjects> objects) {
        this.runtime = Objects.requireNonNull(runtime);
        this.objects = Objects.requireNonNull(objects);
    }

    GeneratedWorkReader.Publication publish(GeneratedWorkReader.Scope scope, WriteCommitEntry write,
            GeneratedColumnSet definitions, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var active = runtime.get();
        Runnable live = () -> {
            active.requireConfirmedReady(workflow);
            if (!scope.holder().equals(active.currentProcessFence())) throw new IllegalStateException("Generated holder changed");
        };
        live.run();
        var client = active.generatedPublication();
        var query = write.queryId();
        var work = client.work().original(scope, query, deadline, workflow);
        if (write.state() != WriteCommitState.COMMITTED || !work.fingerprint().equals(write.commitFingerprint())
                || !work.tenant().equals(write.tenantId()) || !work.principal().equals(write.principal())
                || !work.declaration().equals(write.authorizationReceipt().declaration().generatedColumnsSha256())) {
            throw mismatch();
        }
        var builds = new ArrayList<GenerationClient.Work>();
        if (definitions.getDefinitionsCount() == 0 || definitions.getDefinitionsCount() > 256) throw mismatch();
        for (var column : definitions.getDefinitionsList()) {
            live.run();
            var target = active.generationJobs().generatedTarget(work, column.getTargetColumn(), deadline, workflow)
                    .orElseThrow(() -> new IOException("The original generated target has not been admitted"));
            // A successor can reach publication without compiling or submitting any of these targets.
            var original = MetaGenerationJobs.restore(target.original());
            if (original.job().executionKind() != GenerationExecutionKind.BUILD
                    || !GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(original.job().artifactType())
                    || !original.job().sourceSnapshot().equals(Long.toString(work.source().snapshot()))
                    || !MetaGeneratedBuilds.matchesReceipt(write.authorizationReceipt(),
                            original.dispatch().authorizationScope())) throw mismatch();
            builds.add(target);
        }
        var manifest = GeneratedAppendManifest.of(work, definitions, builds);
        var key = GeneratedPublicationClient.key(work.proposal(), manifest.build(), manifest.digest());
        var storage = objects.get();
        var bytes = manifest.bytes().toByteArray();
        var prepared = storage.prepare(key, bytes, manifest.digest(), LIMIT);
        var claim = new GeneratedPublicationClient.Manifest(query, work.proposal(), manifest.build(), prepared.target(),
                manifest.digest());
        var intent = new GeneratedPublicationClient.Intent(active.sourceActor(deadline), scope.holder(), scope.epoch(),
                work.revision(), claim, Optional.of(definitions.toByteString()));
        if (work.publication().isEmpty()) {
            live.run();
            MetaSourceObjects.committed(client.mutateOrResolve(intent, new SourceObjectTransfer.Reserve(), deadline, workflow));
        }
        var current = observation(client, scope, work, claim, deadline, workflow);
        switch (current.state()) {
            case RESERVED -> storage.transfer(prepared, intent, client, client, deadline, workflow, live,
                    "application/octet-stream");
            case STARTED -> throw new IOException("Original generated manifest PUT has no acknowledged provider revision");
            case ACKNOWLEDGED, VERIFIED -> {
                var revision = current.original().orElseThrow();
                var proof = current.start().orElseThrow();
                if (!Arrays.equals(bytes, storage.read(revision, manifest.digest(), LIMIT, workflow, live))) throw mismatch();
                live.run();
                if (current.state() == GeneratedWorkReader.State.ACKNOWLEDGED) {
                    MetaSourceObjects.committed(client.mutateOrResolve(intent,
                            new SourceObjectTransfer.Verify(proof, revision), deadline, workflow));
                }
                live.run();
                MetaSourceObjects.committed(client.mutateOrResolve(intent, new SourceObjectTransfer.Commit(proof, revision),
                        deadline, workflow));
            }
            case PUBLISHED -> { /* Select and verify the exact published revision below, including on recovery. */ }
        }
        var published = observation(client, scope, work, claim, deadline, workflow);
        if (published.state() != GeneratedWorkReader.State.PUBLISHED
                || !Arrays.equals(bytes, storage.read(published.original().orElseThrow(), manifest.digest(),
                        LIMIT, workflow, live))) throw mismatch();
        live.run();
        return published;
    }

    private static GeneratedWorkReader.Publication observation(GeneratedPublicationClient client,
            GeneratedWorkReader.Scope scope, GeneratedWorkReader.Work expected, GeneratedPublicationClient.Manifest claim,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var observed = client.work().original(scope, expected.query(), deadline, workflow);
        if (!observed.tenant().equals(expected.tenant()) || !observed.principal().equals(expected.principal())
                || !observed.fingerprint().equals(expected.fingerprint()) || !observed.source().equals(expected.source())
                || !observed.declaration().equals(expected.declaration()) || !observed.proposal().equals(expected.proposal())
                || observed.revision() != expected.revision()) throw mismatch();
        var publication = observed.publication().orElseThrow(MetaGeneratedOutputs::mismatch);
        if (!claim.equals(publication.manifest())) throw mismatch();
        return publication;
    }

    private static IOException mismatch() {
        return new IOException("Generated publication does not match the original source and native receipts");
    }
}
