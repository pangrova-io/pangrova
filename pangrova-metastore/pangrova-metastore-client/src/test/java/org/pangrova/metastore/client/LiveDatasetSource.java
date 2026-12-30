package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMemberKind;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** A roster of the exact versioned SDK objects retained by the parent process. */
record LiveDatasetSource(String root, UUID uuid, String first, SourceBootstrapCodec.ReadSnapshot snapshot) {
    private record Input(String uri, TransferObject object) {
        static Input read(DataInputStream in, String scope, String root) throws IOException {
            String uri = in.readUTF();
            if (!uri.startsWith(root + "/")) throw new IOException("Foreign Dataset table root");
            String key = URI.create(uri).getRawPath().substring(1);
            var exact = new ExactObjectRevision(StorageType.S3, scope, key, in.readUTF(), in.readLong());
            return new Input(uri, new TransferObject(exact, in.readUTF()));
        }
    }

    static LiveDatasetSource read(Path directory) throws IOException {
        return readFile(directory.resolve("dataset.source"));
    }

    static LiveDatasetSource readFile(Path receipt) throws IOException {
        try (var in = new DataInputStream(Files.newInputStream(receipt))) {
            String root = in.readUTF();
            var uuid = UUID.fromString(in.readUTF());
            long id = in.readLong();
            String scope = in.readUTF();
            var initial = Input.read(in, scope, root);
            var head = Input.read(in, scope, root);
            var members = new ArrayList<ReadMember>();
            for (var kind : List.of(ReadMemberKind.DATA, ReadMemberKind.MANIFEST, ReadMemberKind.MANIFEST_LIST)) {
                members.add(new ReadMember(kind, Input.read(in, scope, root).object()));
            }
            if (in.read() != -1) throw new IOException("Unexpected Dataset member");
            members.sort(Comparator.comparing(item -> item.object().revision().objectKey()));
            var selected = new SourceBootstrapCodec.ReadSnapshot(2, head.uri(), id, head.object(), members);
            return new LiveDatasetSource(root, uuid, initial.uri(), selected);
        }
    }

    SourceBootstrapCodec.Row policy() { return policy("source"); }

    SourceBootstrapCodec.Row policy(String table) {
        return SourceBootstrapCodec.aclIcebergRead("tenant-a", "lake", "raw", table, "iceberg-inc", uuid,
                new SourceBootstrapCodec.ReadSubject("owner", 1, List.of("dataset-owner")), snapshot, Optional.empty(),
                List.of(new SourceBootstrapCodec.ReadColumn(1, "label", true, Optional.empty())));
    }

    void register(ManagedIcebergCatalogAuthorityClient client) {
        commit(client, new ManagedIcebergCatalogIntentCodec.CreateNamespace("raw", Map.of()));
        registerTable(client, "source");
    }

    void registerTable(ManagedIcebergCatalogAuthorityClient client, String table) {
        long prior = commit(client, new ManagedIcebergCatalogIntentCodec.CreateTable(
                "raw", table, uuid, root, first, 2, Optional.empty()), table);
        assertEquals(snapshot.headRevision(), commit(client, new ManagedIcebergCatalogIntentCodec.CommitTable(
                "raw", table, uuid, prior, first, 2, snapshot.metadataLocation(), Optional.empty()), table));
    }

    private static long commit(ManagedIcebergCatalogAuthorityClient client, ManagedIcebergCatalogIntentCodec.Action action) {
        return commit(client,action,"source");
    }
    private static long commit(ManagedIcebergCatalogAuthorityClient client, ManagedIcebergCatalogIntentCodec.Action action, String table) {
        var intent = client.intent("tenant-a", "lake-owner", "lake", "iceberg-inc", 1, action);
        var timeout = Duration.ofSeconds(10);
        var end = MetaCallDeadline.absoluteAfter(timeout);
        var result = client.mutate(intent, ByteString.copyFromUtf8("dataset-" + action.tag() + ("source".equals(table) ? "" : "-" + table)), end,
                MetaCallDeadline.start(end, timeout));
        return assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class, result,
                result::toString).receipt().headRevision();
    }
}
