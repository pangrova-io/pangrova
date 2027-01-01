package org.pangrova.connector.iceberg;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.iceberg.IcebergReservedObjectWriter.Slot;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** SDK-only contract for an isolated writer. No catalog, execution or publication rights are issued here. */
final class IcebergReceiptLedgerFixture implements IcebergReservedObjectWriter.Ledger, AutoCloseable {
    private enum State { RESERVED, STARTED, ACKNOWLEDGED, VERIFIED }

    private record Row(UUID id, String execution, CatalogObjectMembership.Scope scope, String uri,
            long size, String digest, State state, ExactObjectRevision revision) {
        Slot slot() {
            return new Slot(id, execution, scope, uri, size, digest);
        }

        CatalogObjectMembership.Receipt receipt() {
            return new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, revision.versionId(), size, digest);
        }

        static Row from(Slot slot, State state, ExactObjectRevision revision) {
            return new Row(slot.id(), slot.execution(), slot.scope(), slot.uri(), slot.size(),
                    slot.sha256(), state, revision);
        }
    }

    private final Path directory;
    private final FileChannel owner;
    boolean failConfirmation;

    IcebergReceiptLedgerFixture(Path directory) throws IOException {
        this.directory = Files.createDirectories(directory);
        var channel = FileChannel.open(directory.resolve("owner"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            if (channel.tryLock() == null) throw new IOException("Fixture already has an active writer");
            owner = channel;
        } catch (IOException | RuntimeException error) {
            channel.close();
            throw error;
        }
    }

    private Path path(CatalogObjectMembership.Scope scope, String uri) {
        String key = scope.namespaceId() + "\0" + uri;
        return directory.resolve(Sha256Digests.sha256Hex(key.getBytes(StandardCharsets.UTF_8)) + ".row");
    }

    private Row read(Path file) throws IOException {
        if (!owner.isOpen()) throw new IOException("Fixture writer is closed");
        var row = JsonMapperFactory.shared().readValue(Files.readAllBytes(file), Row.class);
        if (!path(row.scope(), row.uri()).equals(file)) throw new IOException("Fixture row key changed");
        return row;
    }

    private void persist(Row row) throws IOException {
        if (!owner.isOpen()) throw new IOException("Fixture writer is closed");
        var draft = Files.createTempFile(directory, "draft-", ".tmp");
        try {
            try (var output = FileChannel.open(draft, StandardOpenOption.WRITE)) {
                var bytes = ByteBuffer.wrap(JsonMapperFactory.shared().writeValueAsBytes(row));
                while (bytes.hasRemaining()) output.write(bytes);
                output.force(true);
            }
            Files.move(draft, path(row.scope(), row.uri()), StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            try (var parent = FileChannel.open(directory, StandardOpenOption.READ)) {
                parent.force(true);
            }
        } finally {
            Files.deleteIfExists(draft);
        }
    }

    private Row current(Slot slot) throws IOException {
        var row = read(path(slot.scope(), slot.uri()));
        if (!row.equals(Row.from(slot, row.state(), row.revision()))) throw new IOException("Slot binding changed");
        return row;
    }

    @Override
    public synchronized Slot reserve(String execution, CatalogObjectMembership.Scope scope,
            String uri, long bytes, String sha) throws IOException {
        if (!Files.notExists(path(scope, uri))) throw new IOException("Fixture object is already reserved");
        var slot = new Slot(UUID.randomUUID(), execution, scope, uri, bytes, sha);
        persist(Row.from(slot, State.RESERVED, null));
        return slot;
    }

    @Override public synchronized void start(Slot slot) throws IOException {
        if (current(slot).state() != State.RESERVED) throw new IOException("Reservation already consumed");
        persist(Row.from(slot, State.STARTED, null));
    }

    @Override public synchronized void acknowledge(Slot slot, ExactObjectRevision revision) throws IOException {
        if (current(slot).state() != State.STARTED || !revision.scopeSha256().equals(slot.scope().namespaceId())
                || !revision.matchesLocation(slot.uri(), slot.size())) {
            throw new IOException("Original acknowledgment differs from started slot");
        }
        persist(Row.from(slot, State.ACKNOWLEDGED, revision));
    }

    @Override public synchronized ExactObjectRevision acknowledged(Slot slot) throws IOException {
        var row = current(slot);
        if (row.state() != State.ACKNOWLEDGED && row.state() != State.VERIFIED) {
            throw new IOException("No durable original ACK");
        }
        return row.revision();
    }

    @Override public synchronized CatalogObjectMembership.Receipt confirm(Slot slot,
            ExactObjectRevision revision, String digest) throws IOException {
        if (failConfirmation) throw new IOException("fixture confirmation interruption");
        if (!slot.sha256().equals(digest) || !acknowledged(slot).equals(revision)) {
            throw new IOException("Fixture digest or original acknowledgment differs");
        }
        var confirmed = Row.from(slot, State.VERIFIED, revision);
        if (current(slot).state() != State.VERIFIED) persist(confirmed);
        return confirmed.receipt();
    }

    private Row unique(String uri) throws IOException {
        Row selected = null;
        try (var entries = Files.newDirectoryStream(directory, "*.row")) {
            for (var path : entries) {
                var row = read(path);
                if (!row.uri().equals(uri)) continue;
                if (selected != null) throw new IOException("Ambiguous fixture URI");
                selected = row;
            }
        }
        return selected;
    }

    synchronized String state(String uri) throws IOException {
        var row = unique(uri);
        return row == null ? null : row.state().name();
    }

    synchronized Slot slot(String uri) throws IOException {
        var row = unique(uri);
        if (row == null) throw new IOException("No durable slot");
        return row.slot();
    }

    synchronized Map<String, CatalogObjectMembership.Receipt> verified(
            String execution, CatalogObjectMembership.Scope scope) throws IOException {
        var result = new HashMap<String, CatalogObjectMembership.Receipt>();
        try (var entries = Files.newDirectoryStream(directory, "*.row")) {
            for (var path : entries) {
                var row = read(path);
                if (row.state() == State.VERIFIED && row.execution().equals(execution) && row.scope().equals(scope)) {
                    result.put(row.uri(), row.receipt());
                }
            }
        }
        return Map.copyOf(result);
    }

    @Override public synchronized void close() throws IOException {
        owner.close();
    }
}
