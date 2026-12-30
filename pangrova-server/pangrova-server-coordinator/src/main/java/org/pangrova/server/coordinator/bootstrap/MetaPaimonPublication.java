package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.metastore.client.PaimonPublicationClient;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonAppendAuthority.IssuedFixedBatch;
import org.pangrova.protocol.catalog.PaimonAppendAuthority.IssuedObject;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;

import java.net.URI;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/** One SDK invocation over one exact Meta parent and the elected Worker output. */
final class MetaPaimonPublication implements PaimonAppendAuthority.Parent, PaimonAppendAuthority.Reservations,
        PaimonAppendAuthority.Preparations, PaimonCatalogFormat.Publisher {
    // Constructed by Readback before entering the installed SDK. Only its storage work belongs to the plugin.
    private final ConnectorServiceLease.HostContext host = ConnectorServiceLease.captureHostContext();
    private final Plan plan;
    private final Optional<MetaPaimonParent> parent;
    private final Map<String, ExactObjectRevision> inherited = new HashMap<>();
    private final List<byte[]> workers;
    private final List<byte[]> dataWorkers;
    private final PaimonPublicationClient client;
    private final Runnable current;
    private final Consumer<EncodedIntent> candidate;
    private final Runnable confirm;
    // SDK handles live only within this invocation. The authority for every transition is Meta.
    private final Map<String, PaimonStagedObject> slots = new HashMap<>();
    private final Map<PaimonStagedObject, ExactObjectRevision> acknowledgements = new HashMap<>();
    private final Map<String, Receipt> verified = new HashMap<>();
    private PaimonCatalogProposal prepared;
    private List<ExactObjectRevision> members;
    private boolean entered;
    private volatile CommittedWrite committed;

    MetaPaimonPublication(Plan plan, Optional<MetaPaimonParent> parent, List<byte[]> elected,
            PaimonPublicationClient client, Runnable current,
            Consumer<EncodedIntent> candidate, Runnable confirm) {
        this.plan = plan;
        this.parent = parent;
        if ((plan.parentSnapshot() == 0) != parent.isEmpty()) {
            throw new SecurityException("Paimon append lacks its exact parent");
        }
        parent.ifPresent(this::inherit);
        if (elected.isEmpty() || elected.size() > org.pangrova.protocol.catalog.PaimonAppendWinner.MAX_ELECTED) {
            throw new SecurityException("Invalid original Paimon Worker cohort");
        }
        workers = elected.stream().map(byte[]::clone).toList();
        dataWorkers = workers.stream().filter(value -> !PaimonEmptyAppendReceipt.isEnvelope(value)
                && !(org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.isEnvelope(value)
                    && org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(value).emptyMutation())).toList();
        for (byte[] item : workers) {
            if (PaimonEmptyAppendReceipt.isEnvelope(item)
                    && !PaimonEmptyAppendReceipt.decode(item).parentRevision().equals(plan.parentRevision())) {
                throw new SecurityException("Paimon zero-output parent changed");
            }
        }
        this.client = client;
        this.current = host.callback(current);
        this.candidate = candidate;
        this.confirm = host.callback(confirm);
    }

    private void inherit(MetaPaimonParent source) {
        var publication = source.publication();
        if (!publication.root().equals(plan.root()) || publication.snapshot() != plan.parentSnapshot()
                || !publication.revision().equals(plan.parentRevision())) {
            throw new SecurityException("Paimon parent differs from the planned version");
        }
        for (var member : source.members()) {
            var uri = URI.create(member.uri());
            var provider = "s3".equals(uri.getScheme()) ? StorageType.S3 : StorageType.OSS;
            var revision = new ExactObjectRevision(provider, member.namespaceId(), uri.getRawPath().substring(1),
                    member.version(), member.bytes());
            var exact = new ExactReceipt(member.uri(), revision, member.sha256());
            if (!member.equals(exact.toMembershipReceipt(plan.root().scope()))) {
                throw new SecurityException("Paimon inherited object differs from original");
            }
            inherited.put(member.uri(), revision);
            verified.put(member.uri(), member);
        }
    }

    CommittedWrite commit(PaimonCatalogFormat format, PaimonInitialSchema schema, Map<String, String> resolved,
            Path drafts) {
        if (dataWorkers.isEmpty()) {
            require(plan);
            entered = true;
            host.run(() -> client.completeEmpty(workers, candidate));
            confirm.run();
            return CommittedWrite.append(0);
        }
        var authority = new PaimonAppendAuthority(this, this, this);
        try {
            format.appendIssued(plan, schema, authority, resolved, drafts, this);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted Paimon publication", interrupted);
        } catch (RuntimeException rejected) {
            throw rejected;
        } catch (Exception failure) {
            throw new IllegalStateException("Original Paimon SDK publication failed", failure);
        }
        if (committed == null) throw new IllegalStateException("No Paimon journal publication receipt");
        return committed;
    }

    private void require(Plan requested) {
        if (!plan.equals(requested) || entered) {
            throw new SecurityException("Paimon append changed plan or already entered");
        }
        current.run();
    }

    private void require(PaimonStagedObject slot) {
        require(slot.plan());
        if (!slot.equals(slots.get(slot.uri()))) throw new SecurityException("Paimon reservation changed");
    }

    @Override public Optional<PaimonAcceptedRequest> load(Plan requested) {
        require(requested);
        return parent.map(MetaPaimonParent::accepted);
    }

    @Override public List<Receipt> members(Plan requested, PaimonRetainedPublication accepted) {
        require(requested);
        return parent.filter(p -> p.publication().equals(accepted))
                .orElseThrow(() -> new SecurityException("Paimon parent changed")).members();
    }

    @Override public void requireUnissuedRows(Plan requested) {
        throw new SecurityException("Paimon INSERT requires its elected Worker output");
    }

    @Override public synchronized List<IssuedObject> adoptOriginalWorkers(Plan requested) {
        require(requested);
        var elected = dataWorkers.stream().map(PaimonWorkerWriteReceipt::decode).toList();
        return elected.stream().map(receipt -> new IssuedObject(adopt(receipt.object()), receipt)).toList();
    }

    @Override public synchronized List<IssuedFixedBatch> adoptOriginalFixedWorkers(Plan requested) {
        require(requested);
        var elected = dataWorkers.stream().map(PaimonFixedWorkerWriteReceipt::decode).toList();
        return elected.stream().map(receipt -> {
            var objects = receipt.results().stream().flatMap(bucket -> bucket.outputs().stream())
                    .map(output -> adopt(output.object())).toList();
            return new IssuedFixedBatch(receipt, objects);
        }).toList();
    }

    private PaimonStagedObject adopt(ExactReceipt receipt) {
        var version = receipt.revision();
        var slot = allocation(receipt.uri(), version.sizeBytes(), receipt.sha256());
        var member = slot.verified(version, receipt.sha256());
        host.run(() -> client.adopt(receipt));
        acknowledgements.put(slot, version);
        verified.put(slot.uri(), member);
        return slot;
    }

    private PaimonStagedObject allocation(String uri, long bytes, String digest) {
        var slot = new PaimonStagedObject(UUID.randomUUID(), plan, uri, bytes, digest);
        if (prepared != null || inherited.containsKey(uri) || slots.putIfAbsent(uri, slot) != null) {
            throw new SecurityException("Paimon SDK replaced an immutable object");
        }
        return slot;
    }

    @Override public synchronized PaimonStagedObject reserve(Plan requested, String uri, long bytes, String digest) {
        require(requested);
        var slot = allocation(uri, bytes, digest);
        host.run(() -> client.reserve(slot));
        return slot;
    }

    @Override public synchronized void start(PaimonStagedObject slot) {
        require(slot);
        if (acknowledgements.containsKey(slot)) throw new SecurityException("Paimon object already acknowledged");
        host.run(() -> client.start(slot));
    }

    @Override public synchronized void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        require(slot);
        if (acknowledgements.containsKey(slot)) throw new SecurityException("Paimon ACK already recorded");
        host.run(() -> client.acknowledge(slot, revision));
        acknowledgements.put(slot, revision);
    }

    @Override public synchronized ExactObjectRevision observed(PaimonStagedObject slot) {
        require(slot);
        return Objects.requireNonNull(acknowledgements.get(slot), "Missing Paimon original ACK");
    }

    @Override public synchronized Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest) {
        if (!observed(slot).equals(revision)) throw new SecurityException("Paimon readback changed version");
        var member = slot.verified(revision, digest);
        var prior = verified.get(slot.uri());
        if (prior == null) {
            host.run(() -> client.verify(slot, revision));
            verified.put(slot.uri(), member);
        } else if (!member.equals(prior)) {
            throw new SecurityException("Paimon readback changed digest");
        }
        return member;
    }

    @Override public synchronized Optional<PaimonCatalogProposal> restore() {
        return Optional.ofNullable(prepared);
    }

    @Override public synchronized void retain(PaimonCatalogProposal proposal, List<Receipt> receipts) {
        require(plan);
        var root = plan.root();
        var ordered = List.copyOf(receipts);
        if (prepared != null || !root.tableUuid().equals(proposal.tableUuid())
                || !root.branch().equals(proposal.branch()) || !root.scope().equals(proposal.scope())
                || !plan.parentRevision().equals(proposal.parentRevision())
                || proposal.parentSnapshot() != plan.parentSnapshot()
                || !plan.fingerprint().equals(proposal.fingerprint())
                || !CatalogObjectMembership.retained(root.scope(), ordered.iterator()).digest(root.scope())
                        .equals(proposal.membershipDigest())) {
            throw new SecurityException("Paimon SDK proposal changed parent or membership");
        }
        members = ordered.stream().map(member -> {
            if (!member.equals(verified.get(member.uri()))) throw new SecurityException("Unverified Paimon member");
            var prior = inherited.get(member.uri());
            return prior != null ? prior : observed(slots.get(member.uri()));
        }).toList();
        host.run(() -> client.retain(proposal));
        prepared = proposal;
    }

    private CommittedWrite verifiedFixedEffect() {
        if (dataWorkers.size() != 1 || workers.size() != 1) {
            throw new SecurityException("Fixed primary-key publication requires its one original elected writer");
        }
        var fixed = PaimonFixedWorkerWriteReceipt.decode(dataWorkers.get(0));
        if (fixed.mode() == PaimonFixedWriteMode.APPEND || fixed.results().isEmpty()) {
            throw new SecurityException("Missing original SDK primary-key write effects");
        }
        long written = 0;
        for (var bucket : fixed.results()) {
            var effect = bucket.primaryKeyEffect();
            written = Math.addExact(written, effect.logicalRows());
        }
        return fixed.mode() == PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                ? new CommittedWrite(written, written) : CommittedWrite.rewrite(written);
    }

    @Override public synchronized boolean publish(PaimonCatalogCommit request) {
        require(plan);
        boolean append = dataWorkers.stream().allMatch(worker -> !PaimonFixedWorkerWriteReceipt.isEnvelope(worker)
                || PaimonFixedWorkerWriteReceipt.decode(worker).mode() == PaimonFixedWriteMode.APPEND);
        if (prepared == null || !plan.root().schema().equals(request.database())
                || !plan.root().table().equals(request.table()) || !prepared.branch().equals(request.branch())
                || !prepared.tableUuid().equals(request.tableUuid()) || !prepared.fingerprint().equals(request.fingerprint())
                || !prepared.requestDigest().equals(request.requestDigest())
                || request.totalRows() == null || request.totalRows() <= 0
                || (append && (request.deltaRows() == null || request.deltaRows() <= 0
                        || request.deltaRows() > request.totalRows()
                        || (plan.parentSnapshot() == 0 && !request.totalRows().equals(request.deltaRows()))))) {
            throw new SecurityException("Paimon SDK callback differs from the retained original");
        }
        // appendIssued has already reopened the immutable SDK files and recomputed each primary-key
        // effect (including its logical fingerprint). Count that original, not a snapshot delta:
        // an upsert can write a row without adding a new key. Validate before the publication CAS.
        var effect = append ? CommittedWrite.append(request.deltaRows()) : verifiedFixedEffect();
        entered = true;
        host.run(() -> client.publish(prepared, members, candidate));
        confirm.run();
        committed = effect;
        return true;
    }
}
