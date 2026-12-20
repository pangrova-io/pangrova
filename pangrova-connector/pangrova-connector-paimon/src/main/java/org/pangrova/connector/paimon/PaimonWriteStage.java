package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.utils.FileStorePathFactory;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Local SDK view of its verified new objects and exact admitted parent. Physical submission authority is V183,
 * not this process's map. The map is bounded and cannot discover a live key.
 */
final class PaimonWriteStage {
    static final long MAX_SPOOL_BYTES = 1024L * 1024 * 1024;
    private static final int MAX_DRAFTS = 16;

    private final PaimonStagedObject.Plan plan;
    private final PaimonReservedObjectWriter writer;
    private final Optional<PaimonRetainedObjects> parent;
    private final long parentCount;
    private final Map<String, PaimonRetainedObjects.Member> outputs = new HashMap<>();
    private final long spoolLimit;
    private final Path schemaPath;
    private long identityBytes;
    private long spooled;
    private final Map<String, Draft> active = new HashMap<>();
    private boolean sealed;
    private boolean failed;

    PaimonWriteStage(PaimonStagedObject.Plan plan, PaimonReservedObjectWriter writer,
            Optional<PaimonRetainedObjects> admitted, long spoolLimit) {
        if (spoolLimit <= 0 || spoolLimit > MAX_SPOOL_BYTES) {
            throw new IllegalArgumentException("Invalid bounded Paimon SDK spool limit");
        }
        this.plan = Objects.requireNonNull(plan);
        this.writer = Objects.requireNonNull(writer);
        this.spoolLimit = spoolLimit;
        schemaPath = new FileSystemSchemaManager(null, new Path(plan.root().scope().tableRoot()),
                plan.root().branch()).toSchemaPath(plan.root().schemaId());
        admitted.ifPresent(inventory -> inventory.requireScope(plan.root().scope()));
        parent = admitted;
        parentCount = admitted.map(PaimonRetainedObjects::memberCount).orElse(0L);
        identityBytes = admitted.map(PaimonRetainedObjects::identityBytes).orElse(0L);
    }

    synchronized Draft begin(String uri, long capacity) throws IOException {
        return begin(uri, capacity, false);
    }

    /**
     * The SDK requests overwrite mode for new data sidecars and bucket deletion vectors.
     * Only the paired active data draft or the original MOW or LOOKUP attempt can authorize this hint.
     * Both paths still require a new URI and a never-reused durable reservation.
     */
    synchronized Draft beginFile(Path path, long capacity, boolean overwriteHint) throws IOException {
        if (overwriteHint && !writer.ownsDeletionIndex(path.toString())
                && !active.values().stream().anyMatch(draft -> draft.canCreateIndex(path))) {
            throw new IOException("Paimon index output requires its active original data-file draft");
        }
        return begin(path.toString(), capacity, !overwriteHint);
    }

    private Draft begin(String uri, long capacity, boolean fileOutput) throws IOException {
        // Validate layout before allocating local disk or talking to a backend; no reservation has been created yet.
        writer.draft(uri, 0, "0".repeat(64));
        if (uri.startsWith(schemaPath.getParent() + "/") && !schemaPath.toString().equals(uri)) {
            throw new IOException("Paimon append cannot create another schema revision");
        }
        if (sealed || failed) throw new IOException("Paimon SDK staging no longer admits writes");
        if (contains(uri) || active.containsKey(uri)) {
            throw new IOException("Paimon is not allowed to overwrite an admitted or active object");
        }
        if (capacity < 0 || capacity > spoolLimit - spooled || active.size() >= MAX_DRAFTS) {
            failed = true;
            throw new IOException("Paimon aggregate SDK spool budget exceeded");
        }
        var draft = new Draft(uri, capacity, fileOutput);
        active.put(uri, draft);
        spooled += capacity;
        return draft;
    }

    void put(Draft permit, String uri, InputStream in, long bytes, String sha256) throws IOException {
        synchronized (this) {
            if (permit.closed || active.get(uri) != permit || sealed || failed) {
                throw new IOException("Paimon staged write lacks its active local draft");
            }
        }
        try {
            var verified = writer.writeDraft(uri, in, bytes, sha256);
            var slot = verified.slot();
            var receipt = verified.receipt();
            var revision = new org.pangrova.common.file.ExactObjectRevision(slot.provider(), slot.scope(),
                    slot.objectKey(), receipt.version(), receipt.bytes());
            synchronized (this) {
                add(uri, new PaimonRetainedObjects.Member(receipt.namespaceId(), revision, receipt.sha256()));
            }
        } catch (RuntimeException | IOException | Error error) {
            fail();
            throw error;
        }
    }

    /**
     * Admit an original operation-owned ACK only after re-reading its exact version through the same ledger.
     * This phase precedes SDK drafts and holds the stage lock so freeze cannot race receipt verification.
     */
    synchronized void admitVerified(PaimonStagedObject slot, CatalogObjectMembership.ExactReceipt original)
            throws IOException {
        if (sealed || failed || !active.isEmpty() || !slot.plan().equals(plan) || contains(slot.uri())) {
            throw new IOException("Paimon original object belongs to another staging generation");
        }
        try {
            var expected = slot.verified(original.revision(), original.sha256());
            if (!expected.equals(original.toMembershipReceipt(plan.root().scope()))) {
                throw new IOException("Paimon original object differs from its immutable reservation");
            }
            var receipt = writer.verify(slot);
            if (!expected.equals(receipt)) {
                throw new IOException("Paimon verified original object acknowledgement differs");
            }
            add(slot.uri(), new PaimonRetainedObjects.Member(receipt.namespaceId(), original.revision(),
                    receipt.sha256()));
        } catch (RuntimeException | IOException | Error failure) {
            fail();
            throw failure;
        }
    }

    synchronized void fail() { failed = true; }

    boolean isSchemaDirectory(Path path) { return schemaPath.getParent().equals(path); }
    Path schemaPath() { return schemaPath; }

    synchronized PaimonRetainedObjects.Member member(Path path) throws IOException {
        String uri = path.toString();
        var member = outputs.get(uri);
        if (member == null) member = parentMember(uri).orElse(null);
        if (member == null) {
            throw new FileNotFoundException("Not admitted by this Paimon SDK generation: " + path);
        }
        return member;
    }

    private Optional<PaimonRetainedObjects.Member> parentMember(String uri) throws IOException {
        return parent.isEmpty() ? Optional.empty() : parent.orElseThrow().findMember(uri);
    }

    private boolean contains(String uri) throws IOException {
        return outputs.containsKey(uri) || parentMember(uri).isPresent();
    }

    private void seal() throws IOException {
        if (failed || !active.isEmpty()) {
            throw new IOException("Paimon prepare requires all SDK drafts to finish successfully");
        }
        sealed = true;
    }

    /** Worker receipts only; publication independently validates the complete retained membership. */
    synchronized Map<String, PaimonRetainedObjects.Member> freezeOutputs(CatalogObjectMembership.Scope expected)
            throws IOException {
        seal();
        if (!plan.root().scope().equals(expected)) throw new IllegalArgumentException("Paimon stage scope differs");
        return outputs.isEmpty() ? Map.of() : new PaimonRetainedObjects(expected, outputs).members();
    }

    synchronized PaimonRetainedObjects freeze() throws IOException {
        seal();
        if (parent.isEmpty()) return new PaimonRetainedObjects(plan.root().scope(), outputs);
        return parent.orElseThrow().withStagedMembers(outputs);
    }

    private void add(String uri, PaimonRetainedObjects.Member member) throws IOException {
        long used = uri.getBytes(StandardCharsets.UTF_8).length + member.identityBytes();
        if (used > PaimonManifestClosure.Budget.MAX_PATH_BYTES - identityBytes
                || parentCount + outputs.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS
                || parentMember(uri).isPresent() || outputs.putIfAbsent(uri, member) != null) {
            throw new IllegalStateException("Paimon staged append exceeds its retained object inventory");
        }
        identityBytes += used;
    }

    final class Draft implements AutoCloseable {
        private final String uri;
        private final long capacity;
        private final boolean fileOutput;
        private boolean closed;

        private Draft(String uri, long capacity, boolean fileOutput) {
            this.uri = uri;
            this.capacity = capacity;
            this.fileOutput = fileOutput;
        }

        private boolean canCreateIndex(Path requested) {
            if (!fileOutput || closed) return false;
            var primary = new Path(uri);
            var bucket = primary.getParent().getName();
            String bucketPrefix = FileStorePathFactory.BUCKET_PATH_PREFIX;
            if (!bucket.startsWith(bucketPrefix) || primary.getName().endsWith(DataFilePathFactory.INDEX_PATH_SUFFIX)) {
                return false;
            }
            try {
                int number = Integer.parseInt(bucket.substring(bucketPrefix.length()));
                if (number < 0 || !(bucketPrefix + number).equals(bucket)) return false;
            } catch (NumberFormatException invalid) {
                return false;
            }
            return DataFilePathFactory.dataFileToFileIndexPath(primary).equals(requested);
        }

        @Override public void close() {
            synchronized (PaimonWriteStage.this) {
                if (!closed) {
                    closed = true;
                    active.remove(uri, this);
                    spooled -= capacity;
                }
            }
        }
    }
}
