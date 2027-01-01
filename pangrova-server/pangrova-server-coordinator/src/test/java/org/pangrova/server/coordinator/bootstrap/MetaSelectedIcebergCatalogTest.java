package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaSelectedIcebergCatalogTest {
    private static final String ROOT = "s3://bucket/lake/events";
    private static final String DIGEST = "a".repeat(64);
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "events"));
    private static final CatalogDescriptor CATALOG = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
            CatalogState.ACTIVE, Map.of("warehouse", "s3://bucket/lake", "type", "meta"), "", Set.of("tenant"),
            "original", 1);

    @Test
    void refusesBareKeysAndForeignOrClosedSessionsBeforeLookingUpTheCatalog() {
        var entered = new AtomicInteger();
        var lookup = new AtomicInteger();
        var reads = new MetaIcebergServingReads(ref -> { throw new AssertionError(); }, Optional.empty(),
                id -> { lookup.incrementAndGet(); return null; });
        ManagedSourceCatalog.SelectedNative catalog = new MetaSelectedIcebergCatalog(CATALOG,
                new MetaNativeDatasetAuthorities.EligibleReads(value -> false, value -> false,
                        value -> false, value -> false), new MetaCatalogDeploymentProjection(),
                new CoordinatorMetaCatalogAuthority(() -> { throw new AssertionError("No ACL call expected"); }),
                () -> reads);
        assertThat(catalog.selectedDeclaration()).isEqualTo(CATALOG.sourceDeclaration());
        assertThatThrownBy(() -> catalog.retainedIcebergSnapshot(KEY, OptionalLong.empty()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.retainedIcebergInitialSeed(KEY)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.initialIcebergWriteSeed(KEY)).isInstanceOf(SecurityException.class);
        var query = owner(entered, false);
        var valid = session("lake", "tenant", "q", query);
        assertThatThrownBy(() -> catalog.selectedTables(session("lake", "tenant", "q", null), Optional.empty()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.selectedSchemaNames(session("lake", "tenant", "other", query)))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.selectedSchemaProperties(session("other", "tenant", "q", query), "db"))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.selectedIcebergSnapshot(valid,
                new SourceTableKey("another", KEY.table()), OptionalLong.empty())).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> catalog.selectedIcebergInitialSeed(
                session("lake", "tenant", "q", owner(entered, true)), KEY, true)).isInstanceOf(SecurityException.class);
        assertThat(lookup.get()).isZero();
        // Even a matching query ID and tenant do not constitute an admitted state machine.
        assertThatThrownBy(() -> catalog.selectedIcebergSnapshot(valid, KEY, OptionalLong.empty()))
                .isInstanceOf(SecurityException.class);
        assertThat(lookup.get()).isEqualTo(1);
        assertThat(entered.get()).isZero();
    }

    @Test
    void signedRosterBindsEachObjectToTheOriginalMetadataVersion() {
        var input = input(true, Optional.empty(), Optional.empty(), Map.of());
        MetaIcebergServingReads.requireUnrestricted(input);
        var members = MetaIcebergMembers.signed(input);
        var uri = input.table().metadataLocation();
        var files = members.exact(ROOT, uri, input.metadata(), input.metadataSha256());
        assertThat(files).containsOnlyKeys(uri, ROOT + "/metadata/list.avro", ROOT + "/metadata/manifest.avro",
                ROOT + "/data/part.parquet");
        assertThat(files.get(ROOT + "/data/part.parquet").revision().versionId()).isEqualTo("original");
        var other = new ExactObjectRevision(StorageType.S3, DIGEST, input.metadata().objectKey(), "new", 10);
        assertThatThrownBy(() -> members.exact(ROOT, uri, other, input.metadataSha256()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> members.exact(ROOT, uri, input.metadata(), "f".repeat(64)))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void nameResolutionCannotReplaceTheExactSnapshotOrItsNativeEvidence() {
        var selected = input(true, Optional.empty(), Optional.empty(), Map.of());
        assertThat(MetaIcebergServingReads.requireSameSelection(selected, selected)).isSameAs(selected);
        var recreated = input(true, Optional.empty(), Optional.empty(), Map.of());
        assertThatThrownBy(() -> MetaIcebergServingReads.requireSameSelection(selected, recreated))
                .isInstanceOf(SecurityException.class);
        var digestOnly = new IcebergInputReader.Input(selected.uuid(), selected.table(), selected.snapshot(),
                selected.metadata(), selected.metadataSha256(), Optional.of("c".repeat(64)), Optional.empty(),
                List.of(), selected.rowFilter(), selected.columns(), selected.tagRevision(), selected.expiresAt());
        assertThatThrownBy(() -> MetaIcebergServingReads.requireSameSelection(digestOnly, digestOnly))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void sdkFileViewCannotBypassColumnMaskFilterOrTags() {
        for (var input : List.of(input(false, Optional.empty(), Optional.empty(), Map.of()),
                input(true, Optional.of("NULL"), Optional.empty(), Map.of()),
                input(true, Optional.empty(), Optional.of("id > 5"), Map.of()),
                input(true, Optional.empty(), Optional.empty(), Map.of("pii_type", "email")))) {
            assertThatThrownBy(() -> MetaIcebergServingReads.requireUnrestricted(input))
                    .isInstanceOf(SecurityException.class);
        }
    }

    private static ConnectorQueryAuthority owner(AtomicInteger entered, boolean closed) {
        return new ConnectorQueryAuthority() {
            @Override public String queryId() { return "q"; }
            @Override public boolean isClosed() { return closed; }
            @Override public void requireDrained() { assertThat(entered.get()).isZero(); }
            @Override public ConnectorQueryOperation enterOperation() {
                entered.incrementAndGet();
                return entered::decrementAndGet;
            }
        };
    }

    private static ConnectorSession session(String catalog, String tenant, String id, ConnectorQueryAuthority query) {
        return new ConnectorSession() {
            @Override public String getUser() { return "alice"; }
            @Override public Optional<String> getCatalog() { return Optional.of(catalog); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant, "queryId", id); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.ofNullable(query); }
        };
    }

    private static IcebergInputReader.Input input(boolean readable, Optional<String> mask, Optional<String> filter,
            Map<String, String> tags) {
        var uuid = UUID.randomUUID();
        var table = new Table("db", "events", uuid.toString(), ROOT, ROOT + "/metadata/v2.json", null, 2, 2);
        var metadata = new ExactObjectRevision(StorageType.S3, DIGEST, "lake/events/metadata/v2.json", "orig", 10);
        var members = List.of(member(ReadMemberKind.DATA, "data/part.parquet"),
                member(ReadMemberKind.MANIFEST_LIST, "metadata/list.avro"),
                member(ReadMemberKind.MANIFEST, "metadata/manifest.avro"));
        return new IcebergInputReader.Input(uuid, table, new IcebergInputReader.Snapshot(2, 7, DIGEST),
                metadata, DIGEST, Optional.empty(), Optional.of("b".repeat(64)), members, filter,
                List.of(new IcebergInputReader.Column(1, "id", readable, mask, tags)), 1, Instant.MAX);
    }

    private static ReadMember member(ReadMemberKind kind, String path) {
        var revision = new ExactObjectRevision(StorageType.S3, DIGEST, "lake/events/" + path, "original", 10);
        return new ReadMember(kind, new TransferObject(revision, DIGEST));
    }
}
