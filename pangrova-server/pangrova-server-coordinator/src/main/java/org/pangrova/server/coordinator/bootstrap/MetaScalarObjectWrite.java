package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.indexing.connector.ScalarObjectStorage;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexBuildClient;
import org.pangrova.metastore.client.IndexObjectWrite;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents;
import org.pangrova.security.api.secret.SecretResolver;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/** One scheduled build, its one claimed attempt and original object receipts; never a path-level read authority. */
final class MetaScalarObjectWrite implements ScalarArtifactIntents {
    record Output(FileSystemAccessor files, Optional<MetaScalarObjectWrite> custody) {}

    private record Writer(
            MetaIndexBuildClaims.Selected session,
            UUID index,
            int generation,
            UUID attempt,
            Instant deadline,
            MetaCallDeadline budget,
            Consumer<IndexBuildClient.Result> accept) {}

    private final ObjectScope scope;
    private final IndexObjectWrite.Route route;
    private final HashMap<String, IndexObjectWrite.Slot> reserved = new HashMap<>();
    private final HashMap<String, ObjectReceipt> acknowledged = new HashMap<>();
    private Writer writer;

    private MetaScalarObjectWrite(
            IndexAuthorityClient.Scope original, IndexObjectWrite.Route route) {
        scope =
                new ObjectScope(
                        original.tenant(),
                        original.catalog(),
                        original.schema(),
                        original.incarnation(),
                        original.catalogRevision());
        this.route = route;
    }

    static Optional<Output> select(
            String root,
            Optional<FileSystemAccessor> local,
            MetaScalarOriginal original,
            IndexAuthorityClient.Scope scope,
            CatalogDescriptor descriptor,
            SecretResolver secrets) {
        if (local.isPresent())
            return Optional.of(new Output(local.orElseThrow(), Optional.empty()));
        if (!root.equals(original.objects().directory() + "indexes")) return Optional.empty();
        var profile = original.objects().route().profile();
        int mode =
                switch (profile.addressingMode()) {
                    case VIRTUAL_HOSTED -> 1;
                    case PATH_STYLE -> 2;
                    case CNAME -> 3;
                };
        var state =
                new MetaScalarObjectWrite(
                        scope,
                        new IndexObjectWrite.Route(
                                profile.endpoint(),
                                profile.region(),
                                mode,
                                profile.options().getOrDefault("sse-type", ""),
                                profile.options().getOrDefault("sse-kms-key-id", "")));
        return ScalarObjectStorage.forRoot(root, state, secrets)
                .map(
                        objects ->
                                new Output(
                                        objects.resolveBounded(
                                                descriptor,
                                                scope.tenant(),
                                                scope.schema(),
                                                () -> {
                                                    var access = original.objects().access();
                                                    access.requireLive();
                                                    return Duration.ofNanos(
                                                            access.workflow().remainingNanos());
                                                }),
                                        Optional.of(state)));
    }

    synchronized void bind(
            MetaIndexBuildClaims.Selected session,
            UUID index,
            int generation,
            UUID attempt,
            Instant deadline,
            MetaCallDeadline budget,
            Consumer<IndexBuildClient.Result> accept) {
        if (writer != null)
            throw new IllegalStateException("Scalar output already has an enrolled owner");
        writer = new Writer(session, index, generation, attempt, deadline, budget, accept);
    }

    synchronized void reserve(String data, String path, long sequence) {
        if (writer == null
                || reserved.putIfAbsent(path, new IndexObjectWrite.Slot(data, path, sequence))
                        != null) {
            throw new IllegalStateException("Scalar output is not a new original slot");
        }
    }

    private IndexObjectWrite.Slot slot(ObjectScope caller, String path) {
        var slot = reserved.get(path);
        if (!scope.equals(caller) || slot == null || writer == null)
            throw new SecurityException("Unowned scalar object slot");
        return slot;
    }

    @Override
    public synchronized void claimScalarObject(
            ObjectScope owner, String path, ExactObjectRevision.Target target, String sha) {
        var slot = slot(owner, path);
        writer.accept()
                .accept(
                        writer.session()
                                .client()
                                .startObject(
                                        writer.session().enrollment(),
                                        writer.index(),
                                        writer.generation(),
                                        writer.attempt(),
                                        slot,
                                        route,
                                        new ImmutableRootRef.ObjectTarget(target, sha),
                                        writer.deadline(),
                                        writer.budget()));
    }

    @Override
    public synchronized void recordScalarObject(
            ObjectScope owner, String path, ObjectReceipt receipt) {
        var slot = slot(owner, path);
        writer.accept()
                .accept(
                        writer.session()
                                .client()
                                .acknowledgeObject(
                                        writer.session().enrollment(),
                                        writer.index(),
                                        writer.generation(),
                                        writer.attempt(),
                                        slot,
                                        new ImmutableRootRef.ObjectRef(
                                                receipt.object(), receipt.sha256()),
                                        writer.deadline(),
                                        writer.budget()));
        acknowledged.put(path, receipt);
    }

    synchronized ExactObjectRevision confirmed(String path, long size, String checksum) {
        var prior = acknowledged.get(path);
        if (prior == null
                || !prior.object().matchesLocation(path, size)
                || !prior.sha256().equals(checksum)) {
            throw new SecurityException(
                    "Scalar output does not match its original provider acknowledgement");
        }
        return prior.object();
    }
}
