package org.pangrova.testing.integration.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.paimon.PaimonCatalogCommitHandler;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonAppendAuthority.IssuedObject;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Compares SDK callbacks to the immutable bytes on the provider wire. No catalog or SQL authority. */
final class PaimonSdkCapture implements PaimonAppendAuthority.Reservations, PaimonAppendAuthority.Parent,
        PaimonAppendAuthority.Preparations, PaimonCatalogCommitHandler.Publisher {
    record Image(PaimonAcceptedRequest request, List<Receipt> members,
            List<PaimonSdkSessionTests.PublishedObject> writes) {
        long snapshot() { return request.accepted().snapshot(); }
        UUID revision() { return request.accepted().revision(); }
    }

    private final Optional<Image> previous;
    private final Plan plan;
    private final Map<String, PaimonStagedObject> reserved = new HashMap<>();
    private final Set<PaimonStagedObject> started = new HashSet<>();
    private final Map<PaimonStagedObject, ExactObjectRevision> versions = new HashMap<>();
    private final Map<String, Receipt> verified = new HashMap<>();
    private PaimonCatalogProposal proposal;
    private List<Receipt> members;
    private PaimonCatalogCommit callback;
    private int deliveries;

    PaimonSdkCapture(Plan plan, Optional<Image> previous) {
        this.plan = plan;
        this.previous = previous;
        assertThat(plan.parentSnapshot()).isEqualTo(previous.map(Image::snapshot).orElse(0L));
        previous.ifPresent(parent -> {
            assertThat(plan.parentRevision()).isEqualTo(parent.revision());
            assertThat(plan.root()).isEqualTo(parent.request().accepted().root());
            parent.members().forEach(member -> verified.put(member.uri(), member));
        });
    }

    @Override public Optional<PaimonAcceptedRequest> load(Plan requested) {
        assertThat(requested).isEqualTo(plan);
        return previous.map(Image::request);
    }

    @Override public List<Receipt> members(Plan requested, PaimonRetainedPublication accepted) {
        assertThat(load(requested).orElseThrow().accepted()).isEqualTo(accepted);
        return previous.orElseThrow().members();
    }

    @Override public void requireUnissuedRows(Plan requested) {
        assertThat(requested).isEqualTo(plan);
    }

    @Override public List<IssuedObject> adoptOriginalWorkers(Plan requested) {
        throw new AssertionError("The SDK provider probe does not issue Worker tasks");
    }

    int reservations() { return reserved.size(); }

    @Override public PaimonStagedObject reserve(Plan requested, String uri, long bytes, String digest) {
        assertThat(requested).isEqualTo(plan);
        assertThat(proposal).isNull();
        var slot = new PaimonStagedObject(UUID.randomUUID(), requested, uri, bytes, digest);
        assertThat(verified).doesNotContainKey(uri);
        assertThat(reserved.putIfAbsent(uri, slot)).isNull();
        return slot;
    }

    @Override public void start(PaimonStagedObject slot) {
        assertThat(reserved.get(slot.uri())).isEqualTo(slot);
        assertThat(started.add(slot)).isTrue();
    }

    @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        assertThat(started).contains(slot);
        slot.requireRevision(revision);
        assertThat(versions.putIfAbsent(slot, revision)).isNull();
    }

    @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
        return Optional.ofNullable(versions.get(slot)).orElseThrow();
    }

    @Override public Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision, String digest) {
        assertThat(observed(slot)).isEqualTo(revision);
        var receipt = slot.verified(revision, digest);
        assertThat(verified.putIfAbsent(slot.uri(), receipt)).isNull();
        return receipt;
    }

    @Override public synchronized Optional<PaimonCatalogProposal> restore() {
        return Optional.ofNullable(proposal);
    }

    @Override public synchronized void retain(PaimonCatalogProposal prepared, List<Receipt> inventory) {
        assertThat(proposal).isNull();
        assertThat(prepared.parentSnapshot()).isEqualTo(plan.parentSnapshot());
        assertThat(prepared.parentRevision()).isEqualTo(plan.parentRevision());
        assertThat(prepared.fingerprint()).isEqualTo(plan.fingerprint());
        members = List.copyOf(inventory);
        assertThat(members).isNotEmpty().allSatisfy(member -> assertThat(verified.get(member.uri())).isEqualTo(member));
        var scope = plan.root().scope();
        assertThat(CatalogObjectMembership.retained(scope, members.iterator()).digest(scope))
                .isEqualTo(prepared.membershipDigest());
        proposal = prepared;
    }

    @Override public synchronized boolean publish(PaimonCatalogCommit request) {
        if (proposal == null || !request.database().equals(plan.root().schema())
                || !request.table().equals(plan.root().table()) || !request.tableUuid().equals(plan.root().tableUuid())
                || !request.branch().equals(plan.root().branch()) || !request.fingerprint().equals(plan.fingerprint())
                || !request.requestDigest().equals(proposal.requestDigest())
                || !Long.valueOf(plan.parentSnapshot() + 1).equals(request.totalRows())
                || !Long.valueOf(1).equals(request.deltaRows())
                || (callback != null && !callback.equals(request))) {
            throw new SecurityException("Unexpected SDK request on the provider probe");
        }
        callback = request;
        deliveries++;
        return true;
    }

    synchronized Image image() {
        assertThat(deliveries).isGreaterThanOrEqualTo(2);
        assertThat(versions).hasSize(reserved.size());
        var writes = reserved.values().stream().map(slot -> new PaimonSdkSessionTests.PublishedObject(
                observed(slot), verified.get(slot.uri()).sha256())).toList();
        var revision = UUID.nameUUIDFromBytes(proposal.requestWire());
        var snapshot = new PaimonRetainedPublication(plan.root(), revision, plan.parentSnapshot() + 1,
                proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), members.size());
        return new Image(new PaimonAcceptedRequest(snapshot, proposal, PaimonAcceptedRequestKind.APPEND), members, writes);
    }
}
