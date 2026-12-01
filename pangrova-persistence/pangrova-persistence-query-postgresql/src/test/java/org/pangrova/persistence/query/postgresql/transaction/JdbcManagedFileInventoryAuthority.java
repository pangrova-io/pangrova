package org.pangrova.persistence.query.postgresql.transaction;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/**
 * PG-owned verification of immutable winner identity, separate from Native semantic observation.
 *
 * <p>Package-private and intentionally not called by production: a qualified Native receipt producer
 * must first prove it observed every actual written row. This helper cannot derive that fact from
 * SQL inputs, arbitrary FILE URIs, or a caller's assertion. No method authorizes blob deletion.</p>
 */
final class JdbcManagedFileInventoryAuthority {
    private static final int MAX_WINNERS = 4096;
    private static final int MAX_INLINE_IDENTITIES = 256;
    private static final int MAX_DISTINCT_IDENTITIES = 65_536;
    private static final int JDBC_BATCH_SIZE = 512;
    private static final Comparator<ContentIdentity> ORDER = Comparator.comparing(ContentIdentity::tenantScope)
            .thenComparing(ContentIdentity::contentSha256).thenComparingLong(ContentIdentity::size);

    private JdbcManagedFileInventoryAuthority() {}

    record ContentIdentity(String tenantScope, String contentSha256, long size) {
        ContentIdentity {
            requireDigest(tenantScope);
            requireDigest(contentSha256);
            if (size < 0) throw new IllegalArgumentException("Managed FILE size is negative");
        }
    }

    record VerifiedAttempt(int winnerOrdinal, String fragmentSha256, String attemptSha256, String receiptSha256,
            long inspectedRows, List<ContentIdentity> objects) {
        VerifiedAttempt {
            requireDigest(fragmentSha256);
            requireDigest(attemptSha256);
            requireDigest(receiptSha256);
            objects = List.copyOf(objects);
            if (winnerOrdinal < 0 || inspectedRows < 0 || objects.size() > MAX_INLINE_IDENTITIES) {
                throw new IllegalArgumentException("Managed FILE winner evidence exceeds supported bounds");
            }
            ContentIdentity previous = null;
            for (var value : objects) {
                if (previous != null && ORDER.compare(previous, value) >= 0) {
                    throw new IllegalArgumentException("Managed FILE winner identities must be canonical and unique");
                }
                previous = value;
            }
        }
    }

    record VerifiedInventory(List<VerifiedAttempt> attempts) {
        VerifiedInventory {
            attempts = List.copyOf(attempts);
            if (attempts.isEmpty() || attempts.size() > MAX_WINNERS) {
                throw new IllegalArgumentException("Managed FILE inventory requires bounded exact winners");
            }
        }
    }

    /**
     * Only a future qualified ingress may call this in its current owner
     * transaction, supplying the composition-owned execution fence.
     */
    static void recordVerified(Connection connection, ExecutionTransactionFence fence, ExecutionAnchor owner,
            String fingerprint, VerifiedInventory inventory) throws SQLException {
        Objects.requireNonNull(fence, "executionFence");
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Managed FILE inventory requires a caller-owned transaction");
        }
        fence.requireCurrent(connection, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken());
        var intent = JdbcWriteCommitJournal.lockIntent(connection, owner.executionId());
        requirePending(intent, owner, fingerprint);
        var validated = validate(intent, inventory);
        requireAdmission(connection, intent, inventory.attempts().size(), validated.winnersSha256());
        if (recordHeader(connection, fingerprint, validated)) {
            recordAttempts(connection, fingerprint, inventory.attempts());
            recordRoots(connection, fingerprint, validated.roots());
        }
        requireComplete(connection, fingerprint, validated.inventorySha256());
        fence.requireCurrent(connection, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken());
    }

    private static void requirePending(WriteCommitEntry intent, ExecutionAnchor owner, String fingerprint) {
        if (intent.state() != WriteCommitState.PENDING || intent.publication() != null
                || !intent.commitFingerprint().equals(fingerprint)
                || intent.ownerId() == null || intent.executionFencingToken() <= 0
                || intent.executionFencingToken() > owner.fencingToken()
                || (intent.executionFencingToken() == owner.fencingToken()
                    && (!intent.ownerId().equals(owner.ownerId())
                        || !intent.ownerIncarnation().equals(owner.ownerIncarnation())))) {
            throw new IllegalStateException("Managed FILE inventory differs from current exact redo owner");
        }
    }

    private static ValidatedInventory validate(WriteCommitEntry intent, VerifiedInventory inventory) {
        var fragments = intent.fragments();
        if (fragments.size() != inventory.attempts().size()) {
            throw new IllegalArgumentException("Managed FILE inventory does not cover every elected winner");
        }
        String tenantScope = Sha256Digests.sha256Hex(intent.tenantId());
        var winners = digest();
        var receipt = digest();
        receipt.update("PANGROVA_MANAGED_FILE_INVENTORY_V1".getBytes(StandardCharsets.UTF_8));
        putInt(receipt, fragments.size());
        var attemptSet = new HashSet<String>();
        var fragmentSet = new HashSet<String>();
        var roots = new TreeMap<String, ContentIdentity>();
        long rows = 0;
        int observed = 0;
        for (int ordinal = 0; ordinal < fragments.size(); ordinal++) {
            var attempt = inventory.attempts().get(ordinal);
            String fragmentSha = Sha256Digests.sha256Hex(fragments.get(ordinal));
            if (attempt.winnerOrdinal() != ordinal || !Sha256Digests.equalSha256(fragmentSha, attempt.fragmentSha256())
                    || !fragmentSet.add(fragmentSha) || !attemptSet.add(attempt.attemptSha256())) {
                throw new IllegalArgumentException("Managed FILE evidence differs from exact elected winner order");
            }
            winners.update(fragmentSha.getBytes(StandardCharsets.UTF_8));
            putDigest(receipt, fragmentSha);
            putDigest(receipt, attempt.attemptSha256());
            putDigest(receipt, attempt.receiptSha256());
            putLong(receipt, attempt.inspectedRows());
            putInt(receipt, attempt.objects().size());
            observed = Math.addExact(observed, attempt.objects().size());
            if (observed > MAX_DISTINCT_IDENTITIES) {
                throw new IllegalArgumentException("Managed FILE inventory exceeds bounded observations");
            }
            rows = Math.addExact(rows, attempt.inspectedRows());
            for (var object : attempt.objects()) {
                if (!tenantScope.equals(object.tenantScope())) {
                    throw new IllegalArgumentException("Managed FILE object belongs to another tenant");
                }
                var previous = roots.putIfAbsent(object.contentSha256(), object);
                if ((previous != null && previous.size() != object.size())
                        || roots.size() > MAX_DISTINCT_IDENTITIES) {
                    throw new IllegalArgumentException("Managed FILE identities conflict or exceed bounded inventory");
                }
                putDigest(receipt, object.tenantScope());
                putDigest(receipt, object.contentSha256());
                putLong(receipt, object.size());
            }
        }
        return new ValidatedInventory(HexFormat.of().formatHex(winners.digest()),
                HexFormat.of().formatHex(receipt.digest()), rows, List.copyOf(roots.values()));
    }

    private static void requireAdmission(Connection connection, WriteCommitEntry intent, int winnerCount,
            String winnersSha256) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_file_write_admissions "
                + "WHERE fingerprint=? AND execution_id=? AND tenant_id=? AND catalog_name=? AND table_name=? "
                + "AND base_snapshot_id=? AND write_mode=? AND winner_count=? AND winners_sha256=? FOR SHARE")) {
            statement.setString(1, intent.commitFingerprint());
            statement.setString(2, intent.queryId());
            statement.setString(3, intent.tenantId());
            statement.setString(4, intent.catalogName());
            statement.setString(5, intent.tableName());
            statement.setLong(6, intent.baseSnapshotId());
            statement.setString(7, intent.writeMode());
            statement.setInt(8, winnerCount);
            statement.setString(9, winnersSha256);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Managed FILE original write admission differs");
            }
        }
    }

    private static boolean recordHeader(Connection connection, String fingerprint, ValidatedInventory inventory)
            throws SQLException {
        boolean inserted;
        try (var statement = connection.prepareStatement("INSERT INTO managed_file_verified_write_inventories "
                + "(fingerprint,inventory_sha256,inspected_rows,object_count) VALUES (?,?,?,?) "
                + "ON CONFLICT DO NOTHING")) {
            statement.setString(1, fingerprint);
            statement.setString(2, inventory.inventorySha256());
            statement.setLong(3, inventory.rows());
            statement.setInt(4, inventory.roots().size());
            inserted = statement.executeUpdate() == 1;
        }
        if (!inserted) {
            try (var statement = connection.prepareStatement("SELECT 1 FROM managed_file_verified_write_inventories "
                    + "WHERE fingerprint=? AND inventory_sha256=? AND inspected_rows=? AND object_count=?")) {
                statement.setString(1, fingerprint);
                statement.setString(2, inventory.inventorySha256());
                statement.setLong(3, inventory.rows());
                statement.setInt(4, inventory.roots().size());
                try (var result = statement.executeQuery()) {
                    if (!result.next()) {
                        throw new IllegalStateException("Managed FILE immutable inventory replay differs");
                    }
                }
            }
        }
        return inserted;
    }

    private static void requireComplete(Connection connection, String fingerprint, String inventorySha256)
            throws SQLException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_file_complete_write_inventories "
                + "WHERE fingerprint=? AND inventory_sha256=?")) {
            statement.setString(1, fingerprint);
            statement.setString(2, inventorySha256);
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Managed FILE inventory is incomplete");
            }
        }
    }

    private static void recordAttempts(Connection connection, String fingerprint, List<VerifiedAttempt> attempts)
            throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO managed_file_verified_attempts "
                + "(fingerprint,winner_ordinal,fragment_sha256,attempt_sha256,receipt_sha256,inspected_rows,"
                + "object_count) VALUES (?,?,?,?,?,?,?)")) {
            int pending = 0;
            for (var attempt : attempts) {
                statement.setString(1, fingerprint);
                statement.setInt(2, attempt.winnerOrdinal());
                statement.setString(3, attempt.fragmentSha256());
                statement.setString(4, attempt.attemptSha256());
                statement.setString(5, attempt.receiptSha256());
                statement.setLong(6, attempt.inspectedRows());
                statement.setInt(7, attempt.objects().size());
                statement.addBatch();
                if (++pending == JDBC_BATCH_SIZE) {
                    statement.executeBatch();
                    pending = 0;
                }
            }
            if (pending > 0) statement.executeBatch();
        }
    }

    private static void recordRoots(Connection connection, String fingerprint, List<ContentIdentity> roots)
            throws SQLException {
        try (var statement = connection.prepareStatement("INSERT INTO managed_file_write_blob_roots "
                + "(fingerprint,blob_tenant_scope,content_sha256,content_bytes) VALUES (?,?,?,?)")) {
            int pending = 0;
            for (var object : roots) {
                statement.setString(1, fingerprint);
                statement.setString(2, object.tenantScope());
                statement.setString(3, object.contentSha256());
                statement.setLong(4, object.size());
                statement.addBatch();
                if (++pending == JDBC_BATCH_SIZE) {
                    statement.executeBatch();
                    pending = 0;
                }
            }
            if (pending > 0) statement.executeBatch();
        }
    }

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("Missing SHA-256 provider", impossible);
        }
    }

    private static void requireDigest(String value) {
        if (!Sha256Digests.isSha256Hex(value)) throw new IllegalArgumentException("Invalid managed FILE digest");
    }

    private static void putDigest(MessageDigest digest, String value) {
        digest.update(HexFormat.of().parseHex(value));
    }

    private static void putLong(MessageDigest digest, long value) {
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(value).array());
    }

    private static void putInt(MessageDigest digest, int value) {
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value).array());
    }

    private record ValidatedInventory(String winnersSha256, String inventorySha256, long rows,
            List<ContentIdentity> roots) {}
}
