package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonSdkCatalogFormat;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Initial;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Selected;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.testing.integration.catalog.PaimonOriginalPublicationData;

import org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation;
import org.pangrova.types.value.TypedRow;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Supplier;

/** Independent process oracle. Every read opens a fresh, authorized Meta view of the exact deployment. */
record ProcessPaimonCatalog(ProcessMetaAuthority meta, Supplier<String> coordinator, SourceCatalogDeclaration declaration, String privateOwner) {
    ProcessPaimonCatalog(ProcessMetaAuthority meta,Supplier<String> coordinator,SourceCatalogDeclaration declaration) {
        this(meta,coordinator,declaration,null);
    }
    record Original(PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members) {
        Original {
            members = List.copyOf(members);
            var proof = request.accepted();
            var scope = proof.root().scope();
            if (proof.memberCount() != members.size() || !CatalogObjectMembership.retained(scope, members.iterator())
                    .digest(scope).equals(proof.membershipSha256())) {
                throw new IllegalStateException("Meta Paimon membership does not match its committed digest");
            }
        }
    }

    record Cut(Initial schema, Optional<Original> original) {}

    private Cut read(SourceTableKey key, long snapshot) {
        if (!key.tenant().equals(ProcessSecurityAuthority.TENANT)) throw new SecurityException("Unexpected tenant");
        try {
            return meta.paimon(coordinator.get(), declaration, key, snapshot,privateOwner);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    org.pangrova.metastore.client.IndexObservationWire.Directory indexDirectory(
            String schema, String table, String indexName) {
        try {
            return meta.indexDirectory(coordinator.get(), declaration.deployment().catalog() + "." + schema + "." + table,
                    indexName);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    org.pangrova.metastore.client.IndexObservationWire.Retained indexRetained(
            String schema, String table, String indexId, int generation) {
        try {
            return meta.indexRetained(coordinator.get(), declaration.deployment().catalog() + "." + schema + "." + table,
                    indexId, generation);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    Optional<Initial> initial(SourceTableKey key) {
        var view = read(key, 0);
        return view.original().isEmpty() ? Optional.of(view.schema()) : Optional.empty();
    }

    Optional<Initial> initialForRead(SourceTableKey key, Initial expected) {
        return initial(key).filter(expected::equals);
    }

    Optional<Selected> select(SourceTableKey key, OptionalLong snapshot) {
        if (snapshot.isPresent() && snapshot.getAsLong() <= 0) throw new IllegalArgumentException("Invalid snapshot");
        var view = read(key, snapshot.orElse(0));
        return view.original().map(original -> new Selected(original.request().accepted(), view.schema().seed(),
                declaration));
    }

    Original original(PaimonRetainedPublication proof) {
        var root = proof.root();
        if (!declaration.deployment().equals(root.deployment())) throw new SecurityException("Wrong deployment");
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        return read(key, proof.snapshot()).original().filter(value -> value.request().accepted().equals(proof))
                .orElseThrow(() -> new SecurityException("Lost original Paimon publication"));
    }

    org.apache.paimon.Snapshot snapshot(PaimonRetainedPublication proof) {
        var observed = original(proof);
        var snapshot = PaimonOriginalPublicationData.verify(proof, observed.members(),
                observed.request().original().requestWire());
        if (snapshot.id() != proof.snapshot() || snapshot.schemaId() != proof.root().schemaId()
                || !snapshot.commitKind().name().equals(observed.request().kind().name())) {
            throw new IllegalStateException("Wrong SDK publication");
        }
        return snapshot;
    }

    List<TypedRow> rows(PaimonRetainedPublication proof) throws Exception {
        var source = original(proof);
        var rows = new ArrayList<TypedRow>();
        new PaimonSdkCatalogFormat().read(source.request(), source.members().iterator(), PaimonQualificationCatalog.sdkProperties(declaration.properties()),
                selected -> {
                    if (!selected.equals(proof) || !source.equals(original(proof))) {
                        throw new IllegalStateException("Paimon read changed during exact scan");
                    }
                }, rows::add);
        return List.copyOf(rows);
    }

    UUID latestCompact(PaimonRetainedPublication proof) throws IOException {
        var table = proof.root().tableUuid();
        return MetaMaintenanceObservation.latestCompact(meta.maintenance(coordinator.get(), table, true), table);
    }

    List<ProcessCompactionPage> pages(PaimonRetainedPublication before, PaimonRetainedPublication after, UUID run)
            throws IOException {
        var parent = original(after).request();
        if (!before.root().tableUuid().equals(after.root().tableUuid())
                || parent.kind() != PaimonAcceptedRequestKind.COMPACT
                || !parent.original().parentRevision().equals(before.revision())
                || parent.original().parentSnapshot() != before.snapshot()) {
            throw new IOException("Compaction publication has a different predecessor");
        }
        var member = coordinator.get();
        var table = before.root().tableUuid();
        var admission = MetaMaintenanceObservation.compact(meta.maintenance(member, run, false), table, run);
        if (!admission.state().name().equals("SUCCEEDED") || !admission.isWorkerCompaction()
                || !admission.versionBefore().equals(org.pangrova.protocol.catalog.PaimonCompactionAuthority
                        .version(before).token())
                || !admission.versionAfter().equals(org.pangrova.protocol.catalog.PaimonCompactionAuthority
                        .version(after).token())) {
            throw new IOException("Different or unsuccessful Paimon maintenance run");
        }
        long epoch = Long.parseLong(admission.details().get("lease_epoch"));
        var pages=settledPages(table,run,epoch);
        long inputs=0,outputs=0;
        for(var page:pages)for(int i=0;i<page.groups().size();i++){
            inputs=Math.addExact(inputs,page.plan().groups().get(i).inputFiles());
            outputs=Math.addExact(outputs,page.groups().get(i).receipt().outputFiles());
        }
        var metrics=org.pangrova.connector.api.compaction.CompactionPublicationMetrics.fromDetails(admission.details()).orElseThrow();
        if(metrics.inputFilesReplaced()!=inputs || metrics.outputFilesPublished()!=outputs)
            throw new IOException("Paimon maintenance counts differ from original elected Worker receipts");
        return pages;
    }

    List<ProcessCompactionPage> settledBeforePublication(PaimonRetainedPublication before, UUID run,
            long epoch) throws IOException {
        var table = before.root().tableUuid();
        var admission = MetaMaintenanceObservation.runningCompact(meta.maintenance(coordinator.get(), run, false), table, run);
        if (!admission.isWorkerCompaction() || !admission.state().name().equals("RUNNING")
                || Long.parseLong(admission.details().get("lease_epoch")) != epoch
                || !admission.versionBefore().equals(org.pangrova.protocol.catalog.PaimonCompactionAuthority.version(before).token())) {
            throw new IOException("No original in-flight Paimon compaction at this cut");
        }
        return settledPages(table, run, epoch);
    }

    org.pangrova.table.api.maintenance.TableMaintenanceRun failedUnsubmitted(PaimonRetainedPublication before,UUID run)throws IOException{
        var terminal=MetaMaintenanceObservation.compact(meta.maintenance(coordinator.get(),run,false),before.root().tableUuid(),run);
        if(!terminal.isWorkerCompaction() || terminal.state()!=org.pangrova.table.api.enums.MaintenanceRunState.FAILED
                || !terminal.versionBefore().equals(org.pangrova.protocol.catalog.PaimonCompactionAuthority.version(before).token())
                || !terminal.versionAfter().isEmpty() || !"RETIRED_BEFORE_METADATA_SUBMISSION".equals(terminal.details().get("compaction_recovery"))){
            throw new IOException("No original unsubmitted Paimon failed terminal");
        }
        return terminal;
    }

    List<ProcessCompactionPage> skipped(PaimonRetainedPublication before, UUID run) throws IOException {
        var table = before.root().tableUuid();
        var record = MetaMaintenanceObservation.compact(meta.maintenance(coordinator.get(), run, false), table, run);
        if (!"SKIPPED".equals(record.state().name()) || !record.isWorkerCompaction()
                || !org.pangrova.protocol.catalog.PaimonCompactionAuthority.version(before).token().equals(record.versionBefore())
                || !record.versionBefore().equals(record.versionAfter()) || record.details().containsKey("paimon_reference")
                || record.details().containsKey("paimon_snapshot_id")) throw new IOException("Invalid skipped original compaction");
        return settledPages(table, run, Long.parseLong(record.details().get("lease_epoch")));
    }

    private List<ProcessCompactionPage> settledPages(UUID table, UUID run, long epoch) throws IOException {
        var member = coordinator.get();
        var pages = new ArrayList<ProcessCompactionPage>();
        long ordinal = 0;
        while (true) {
            var page = meta.settled(member, table, run, epoch, ordinal);
            if (!pages.isEmpty() && !pages.get(pages.size() - 1).plan().next().orElseThrow()
                    .equals(page.plan().cursor())) {
                throw new IOException("Compaction page chain changed");
            }
            pages.add(page);
            if (page.plan().next().isEmpty()) return List.copyOf(pages);
            var next = page.plan().next().orElseThrow();
            if (next.ordinal() <= ordinal || pages.size() >= 512) throw new IOException("Invalid compaction cursor");
            ordinal = next.ordinal();
        }
    }

    static Cut read(DataInputStream in, SourceCatalogDeclaration declaration, SourceTableKey key,
            long expected) throws IOException {
        var table = UUID.fromString(in.readUTF());
        var uri = in.readUTF();
        var scope = new PaimonSdkCatalogFormat().scope(PaimonQualificationCatalog.sdkProperties(declaration.properties()), uri);
        if (!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(scope.namespaceId()), in.readUTF())) {
            throw new IOException("Paimon object scope changed");
        }
        var reference = UUID.fromString(in.readUTF());
        PaimonWriteTaskContract.requireReference(reference);
        long id = in.readLong();
        var root = new PaimonRetainedPublication.Root(declaration.deployment(), key.tenant(), table, "main",
                key.table().schema(), key.table().table(), scope, id, in.readUTF());
        var digest = in.readUTF();
        var seed = PaimonInitialSchema.restore(root.schemaFingerprint(), PaimonInitialSchema.expectedUri(uri, id),
                bytes(in, PaimonInitialSchema.MAX_BYTES), digest);
        var initial = new Initial(root, reference, seed, declaration);
        if (!in.readBoolean()) {
            if (expected > 0) throw new IOException("Missing retained Paimon publication");
            return new Cut(initial, Optional.empty());
        }
        long snapshot = in.readLong();
        if (expected > 0 && snapshot != expected) throw new IOException("Wrong Paimon snapshot");
        var revision = UUID.fromString(in.readUTF());
        var parent = UUID.fromString(in.readUTF());
        PaimonWriteTaskContract.requireReference(revision);
        PaimonWriteTaskContract.requireReference(parent);
        String fingerprint = in.readUTF();
        String requestSha = in.readUTF();
        String membership = in.readUTF();
        var kind = in.readBoolean() ? PaimonAcceptedRequestKind.COMPACT : PaimonAcceptedRequestKind.APPEND;
        var request = new PaimonCatalogProposal(table, "main", scope, parent, snapshot - 1, fingerprint,
                requestSha, bytes(in, PaimonCatalogProposal.MAX_WIRE_BYTES), membership);
        int count = in.readInt();
        var accepted = new PaimonRetainedPublication(root, revision, snapshot, fingerprint, requestSha, membership, count);
        var members = new ArrayList<CatalogObjectMembership.Receipt>();
        if (count <= 0 || count > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
            throw new IOException("Invalid Paimon inventory size");
        }
        for (int n = 0; n < count; n++) {
            members.add(new CatalogObjectMembership.Receipt(scope.namespaceId(), in.readUTF(), in.readUTF(),
                    in.readLong(), in.readUTF()));
        }
        return new Cut(initial, Optional.of(new Original(new PaimonAcceptedRequest(accepted, request, kind), members)));
    }

    private static byte[] bytes(DataInputStream in, int limit) throws IOException {
        int count = in.readInt();
        if (count <= 0 || count > limit) throw new IOException("Invalid Paimon byte count");
        var body = new byte[count];
        in.readFully(body);
        return body;
    }
}
