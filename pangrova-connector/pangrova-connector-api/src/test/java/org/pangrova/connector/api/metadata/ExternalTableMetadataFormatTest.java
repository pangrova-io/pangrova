package org.pangrova.connector.api.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class ExternalTableMetadataFormatTest {
    @Test
    void retainsOnlyExactPrimaryAndSchemaReceiptsForEitherProvider() throws Exception {
        for (String provider : List.of("s3", "oss")) {
            String root = provider + "://fixture/external/table";
            var snapshot = object(root + "/snapshot/snapshot-7", "snapshot-v7", "snapshot");
            var schema = object(root + "/schema/schema-2", "schema-v2", "schema");
            long bytes = snapshot.receipt().revision().sizeBytes() + schema.receipt().revision().sizeBytes();
            var selected = new Selection(provider + "://fixture/external", snapshot.receipt().uri(),
                    7, snapshot.receipt().revision().scopeSha256(), bytes);
            var opened = new ArrayList<String>();
            ExternalTableMetadataFormat.MetadataReader reader = (uri, max) -> {
                opened.add(uri);
                var object = uri.equals(snapshot.receipt().uri()) ? snapshot : schema;
                assertThat(object.receipt().revision().sizeBytes()).isLessThanOrEqualTo(max);
                return object;
            };
            var first = selected.read(reader, selected.metadataUri(), selected.maxBytes());
            var second = selected.read(reader, schema.receipt().uri(),
                    selected.maxBytes() - first.receipt().revision().sizeBytes());
            var observation = selected.observed(root, schema.receipt().sha256(), Optional.empty(),
                    "snapshot-identity-7", List.of(first.receipt(), second.receipt()));
            assertThat(selected.requireObservation(observation)).isSameAs(observation);
            assertThat(observation.tableIdentity()).isEmpty();
            assertThat(observation.primaryMetadataSha256()).isEqualTo(snapshot.receipt().sha256());
            assertThat(opened).containsExactly(snapshot.receipt().uri(), schema.receipt().uri());
            assertThat(observation.receipts()).containsExactly(snapshot.receipt(), schema.receipt());
            byte[] copy = first.bytes();
            copy[0] = 0;
            assertThat(first.bytes()).containsExactly("snapshot".getBytes(StandardCharsets.UTF_8));
        }
    }

    private static MetadataObject object(String uri, String version, String value) {
        var provider = StorageObjectScope.requireRemoteProvider(uri);
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        var revision = new ExactObjectRevision(provider, Sha256Digests.sha256Hex("fixture-route"),
                java.net.URI.create(uri).getPath().substring(1), version, bytes.length);
        return new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)), bytes);
    }
}
