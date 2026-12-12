package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.types.value.TypedRow;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonHostCallbacksTest {
    @Test
    void originalAuthorityAndRowCallbacksRunInTheirHostContext() throws Exception {
        var thread = Thread.currentThread();
        ClassLoader host = thread.getContextClassLoader();
        var callbacks = new PaimonHostCallbacks();
        var operations = new ArrayList<String>();
        var authority = new RecordingAuthority(host, operations);
        var ports = callbacks.append(new PaimonAppendAuthority(authority, authority, authority));
        var row = TypedRow.builder().putRaw("id", 17L).build();
        var rows = callbacks.iterator(List.of(row).iterator());
        var observed = new ArrayList<TypedRow>();
        var consumer = callbacks.<TypedRow>consumer(value -> {
            assertThat(thread.getContextClassLoader()).isSameAs(host);
            observed.add(value);
        });
        var plan = createPlan();
        String uri = plan.root().scope().tableRoot() + "/data-17.parquet";
        String digest = Sha256Digests.sha256Hex("ordinary data");
        var checkpoint = callbacks.checkpoint(() -> authority.called("checkpoint"));
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            thread.setContextClassLoader(plugin);
            try {
                checkpoint.run();
                ports.reservations().requireUnissuedRows(plan);
                assertThat(ports.parent().load(plan)).isEmpty();
                assertThat(ports.preparations().restore()).isEmpty();
                assertThat(rows.hasNext()).isTrue();
                consumer.accept(rows.next());
                assertThat(rows.hasNext()).isFalse();
                var slot = ports.reservations().reserve(plan, uri, 13, digest);
                ports.reservations().start(slot);
                var revision = new ExactObjectRevision(StorageType.S3, slot.scope(), slot.objectKey(),
                        "provider-version", slot.bytes());
                ports.reservations().acknowledge(slot, revision);
                assertThat(ports.reservations().observed(slot)).isEqualTo(revision);
                assertThat(ports.reservations().confirm(slot, revision, digest)).isEqualTo(slot.verified(revision, digest));
                assertThat(thread.getContextClassLoader()).isSameAs(plugin);
            } finally {
                thread.setContextClassLoader(host);
            }
        }
        assertThat(observed).containsExactly(row);
        assertThat(operations).containsExactly("checkpoint", "unissued", "parent", "restore", "reserve", "start",
                "acknowledge", "observed", "confirm");
    }

    @Test
    void retainedMembershipFetchesOnlyDemandedPagesInHostContext() throws Exception {
        var thread = Thread.currentThread();
        ClassLoader host = thread.getContextClassLoader();
        var callbacks = new PaimonHostCallbacks();
        var root = createPlan().root();
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), 1, "c".repeat(64),
                "d".repeat(64), "e".repeat(64), 513);
        var starts = new ArrayList<Integer>();
        var members = callbacks.iterator(publication.sdkMembers(start -> {
            assertThat(thread.getContextClassLoader()).isSameAs(host);
            starts.add(start);
            return java.util.stream.IntStream.range(start, Math.min(start + 256, 513))
                    .mapToObj(i -> new CatalogObjectMembership.Receipt(root.scope().namespaceId(),
                            root.scope().tableRoot() + "/data-" + i, "version-" + i, 17, "a".repeat(64))).toList();
        }, () -> assertThat(thread.getContextClassLoader()).isSameAs(host)));
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            thread.setContextClassLoader(plugin);
            try {
                assertThat(members.hasNext()).isTrue();
                assertThat(starts).isEmpty();
                for (int i = 0; i < 513; i++) {
                    assertThat(members.next().version()).isEqualTo("version-" + i);
                    assertThat(starts).hasSize(i / 256 + 1);
                    assertThat(thread.getContextClassLoader()).isSameAs(plugin);
                }
                assertThat(members.hasNext()).isFalse();
                assertThatThrownBy(members::next).isInstanceOf(java.util.NoSuchElementException.class);
                assertThat(starts).containsExactly(0, 256, 512);
            } finally {
                thread.setContextClassLoader(host);
            }
        }
    }

    @Test
    void retainedMembershipKeepsTheIdentityLimitAcrossPages() {
        var root = createPlan().root();
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), 1, "c".repeat(64),
                "d".repeat(64), "e".repeat(64), 4096);
        var receipt = new CatalogObjectMembership.Receipt(root.scope().namespaceId(),
                root.scope().tableRoot() + "/" + "x".repeat(4096), "version", 17, "a".repeat(64));
        long limit = PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES
                / PaimonRetainedPublication.sdkIdentityBytes(receipt);
        var members = publication.sdkMembers(start -> java.util.Collections.nCopies(256, receipt), () -> {});
        for (long i = 0; i < limit; i++) assertThat(members.next()).isEqualTo(receipt);
        assertThatThrownBy(members::next).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("identity budget");
        var stopped = publication.sdkMembers(start -> List.of(), () -> {});
        assertThatThrownBy(stopped::next).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("accepted count");
    }

    private static PaimonStagedObject.Plan createPlan() {
        var deployment = new SourceCatalogDeployment("lake", UUID.randomUUID().toString(), 1);
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "s3://bucket/warehouse/table");
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", UUID.randomUUID(), "main",
                "db", "table", scope, 0, "b".repeat(64));
        return new PaimonStagedObject.Plan(root, UUID.randomUUID(), 0, "c".repeat(64));
    }

    private static final class RecordingAuthority implements PaimonAppendAuthority.Parent,
            PaimonAppendAuthority.Reservations, PaimonAppendAuthority.Preparations {
        private final ClassLoader host;
        private final List<String> operations;
        private ExactObjectRevision revision;

        private RecordingAuthority(ClassLoader host, List<String> operations) {
            this.host = host;
            this.operations = operations;
        }

        private void called(String name) {
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            operations.add(name);
        }

        @Override public Optional<PaimonAcceptedRequest> load(PaimonStagedObject.Plan plan) {
            called("parent");
            return Optional.empty();
        }

        @Override public List<CatalogObjectMembership.Receipt> members(PaimonStagedObject.Plan plan,
                PaimonRetainedPublication accepted) {
            called("members");
            return List.of();
        }

        @Override public Optional<PaimonCatalogProposal> restore() {
            called("restore");
            return Optional.empty();
        }

        @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts) {
            called("retain");
        }

        @Override public void requireUnissuedRows(PaimonStagedObject.Plan plan) { called("unissued"); }

        @Override public List<PaimonAppendAuthority.IssuedObject> adoptOriginalWorkers(PaimonStagedObject.Plan plan) {
            called("adopt");
            return List.of();
        }

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256) {
            called("reserve");
            return new PaimonStagedObject(UUID.randomUUID(), plan, uri, bytes, sha256);
        }

        @Override public void start(PaimonStagedObject slot) { called("start"); }

        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision observed) {
            called("acknowledge");
            revision = observed;
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            called("observed");
            return revision;
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot,
                ExactObjectRevision observed, String digest) {
            called("confirm");
            return slot.verified(observed, digest);
        }
    }
}
