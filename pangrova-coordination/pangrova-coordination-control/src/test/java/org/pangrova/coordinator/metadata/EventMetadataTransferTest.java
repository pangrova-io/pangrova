package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class EventMetadataTransferTest {
    private static final String PATH = "_transactions/0-12345678-1234-4234-b234-123456789012.txn";
    private static final ByteString BODY = ByteString.copyFromUtf8("original event metadata");
    private static final SourceTableState TABLE = new SourceTableState(
            new SourceTableKey("tenant", new SchemaTableName("default", "events")), "events",
            "s3://fixture-bucket/warehouse/events", 1, 1, 0, 0, new byte[32], new byte[]{1});
    private static final CatalogDescriptor CATALOG = new CatalogDescriptor("events", CatalogType.CONNECTOR,
            "lance", CatalogState.ACTIVE, Map.of("warehouse", "s3://fixture-bucket/warehouse",
                    "native.storage.s3.endpoint", "https://storage.invalid", "native.storage.s3.region", "us-east-1",
                    "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                    "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture"),
            "", Set.of("tenant"));

    @Test
    void checksTheAcknowledgedVersionOnlyAfterDurableStart() {
        var store = new Store();
        var receipt = store.storage().transferEvent(CATALOG, TABLE, PATH, BODY, store::start);
        assertThat(receipt.uri()).isEqualTo(TABLE.datasetUri() + "/" + PATH);
        assertThat(receipt.revision().versionId()).isEqualTo("immutable");
        assertThat(receipt.sha256()).isEqualTo(Sha256Digests.sha256Hex(BODY.toByteArray()));
        assertThat(store.creates).isOne();
    }

    @Test
    void uncertainCreationDoesNotAuthorizeASecondAttemptOrLatestHead() {
        var store = new Store();
        store.loseResponse = true;
        assertThatThrownBy(() -> store.storage().transferEvent(CATALOG, TABLE, PATH, BODY, store::start))
                .isInstanceOf(UncheckedIOException.class);
        assertThatThrownBy(() -> store.storage().transferEvent(CATALOG, TABLE, PATH, BODY, store::start))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.creates).isOne();
    }

    @Test
    void unrelatedPathAndDifferentBaseVersionNeverStart() {
        var store = new Store();
        for (String path : Set.of(PATH.replace("/0-", "/1-"), "../" + PATH, "_pangrova/prepared/not-a-digest.manifest")) {
            assertThatThrownBy(() -> store.storage().transferEvent(CATALOG, TABLE, path, BODY, store::start))
                    .isInstanceOf(SecurityException.class);
        }
        assertThat(store.started).isFalse();
    }

    private static final class Store implements ObjectStoreAccessorProvider {
        boolean started;
        boolean loseResponse;
        int creates;

        OrdinaryPublicationStorage storage() {
            return new OrdinaryPublicationStorage(ref -> { throw new AssertionError(); }, () -> this);
        }
        void start() {
            if (started) throw new IllegalStateException("Already started");
            started = true;
        }
        @Override public StorageType storageType() { return StorageType.S3; }
        @Override public void close() {}
        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
            var ack = new FileStat(PATH, BODY.size(), Instant.EPOCH, null, null, "immutable", null, "immutable");
            return (ObjectStoreAccessor) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{ObjectStoreAccessor.class}, (unused, method, args) -> switch (method.getName()) {
                        case "storageType" -> StorageType.S3;
                        case "supportsExactVersionReads", "supportsExactConditionalCreate" -> true;
                        case "createIfAbsent" -> {
                            assertThat(started).isTrue();
                            creates++;
                            assertThat(args[1]).isEqualTo(PATH);
                            assertThat(((InputStream) args[2]).readAllBytes()).isEqualTo(BODY.toByteArray());
                            if (loseResponse) throw new IOException("Lost original response");
                            yield Optional.of(ack);
                        }
                        case "statRevision", "openRevisionRange" -> {
                            assertThat(((ExactObjectRevision) args[1]).versionId()).isEqualTo("immutable");
                            yield method.getName().equals("statRevision") ? ack : BODY.newInput();
                        }
                        default -> throw new AssertionError(method.getName());
                    });
        }
    }
}
