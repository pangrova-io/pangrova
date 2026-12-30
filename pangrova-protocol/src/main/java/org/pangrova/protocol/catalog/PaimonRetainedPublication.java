package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

/** An exact accepted publication, never a path selector, latest pointer or physical deletion permit. */
@Internal
public record PaimonRetainedPublication(Root root, UUID revision, long snapshot,
        String fingerprint, String requestSha256, String membershipSha256, long memberCount) {
    /** Immutable selected SDK declaration observed from this exact accepted publication. */
    public record ObservedMetadata(PaimonRetainedPublication publication, ConnectorReadSelection selection) {
        public ObservedMetadata {
            Objects.requireNonNull(publication, "publication");
            Objects.requireNonNull(selection, "selection");
            Root root = publication.root();
            var identity = selection.schemaIdentity().orElseThrow(() ->
                    new IllegalArgumentException("Paimon metadata observation lacks selected schema identity"))
                    .tableIdentity();
            if (selection.snapshotId().orElse(-1) != publication.snapshot()
                    || !selection.sourceIdentity().equals(publication.reference().readIdentity())
                    || !selection.declaration().metadata().table().equals(
                            new SchemaTableName(root.schema(), root.table()))
                    || !"PAIMON".equals(identity.format())
                    || !root.tableUuid().toString().equals(identity.formatTableUuid())
                    || !root.scope().tableRoot().equals(identity.location())
                    || !root.schemaFingerprint().equals(identity.schemaFingerprint())) {
                throw new IllegalArgumentException("Paimon metadata observation differs from its accepted publication");
            }
        }
    }

    /** Canonical table-root route for retained SDK and private Native file preparation. */

    public static final long MAX_FROZEN_MEMBERS = 1_048_576;
    public static final int MAX_SDK_INVENTORY_OBJECTS = 32768;
    public static final long MAX_SDK_IDENTITY_BYTES = 16L * 1024 * 1024;

    /** Exact retained receipt identity budget shared by JDBC and the versioned SDK input. */
    public static long sdkIdentityBytes(CatalogObjectMembership.Receipt object) {
        return (long) utf8(object.uri()) + utf8(URI.create(object.uri()).getPath().substring(1))
                + utf8(object.version()) + utf8(object.namespaceId()) + object.sha256().length() + 64;
    }

    /**
     * Borrow one ordinal page at a time from the original owner. Only next() requests a page;
     * callers can check complete consumption without fetching or certifying an unread suffix.
     */
    public Iterator<CatalogObjectMembership.Receipt> sdkMembers(
            java.util.function.IntFunction<List<CatalogObjectMembership.Receipt>> pageAt, Runnable checkpoint) {
        Objects.requireNonNull(pageAt);
        Objects.requireNonNull(checkpoint);
        if (memberCount > MAX_SDK_INVENTORY_OBJECTS) {
            throw new IllegalStateException("Paimon retained membership exceeds SDK limits");
        }
        return new Iterator<>() {
            private Iterator<CatalogObjectMembership.Receipt> page = java.util.Collections.emptyIterator();
            private int delivered;
            private long bytes;

            @Override public boolean hasNext() { return delivered < memberCount; }

            @Override public CatalogObjectMembership.Receipt next() {
                if (!hasNext()) throw new NoSuchElementException();
                if (!page.hasNext()) {
                    checkpoint.run();
                    var rows = pageAt.apply(delivered);
                    if (rows.isEmpty() || rows.size() > PaimonRetainedFileRead.MAX_BATCH
                            || rows.size() > memberCount - delivered) {
                        throw new IllegalStateException("Paimon retained membership differs from its accepted count");
                    }
                    page = List.copyOf(rows).iterator();
                }
                checkpoint.run();
                var receipt = page.next();
                bytes = chargeSdkIdentity(bytes, receipt);
                if (!page.hasNext()) page = java.util.Collections.emptyIterator();
                if (delivered + 1 == memberCount) checkpoint.run();
                delivered++;
                return receipt;
            }
        };
    }

    /** Enforce the SDK cohort budget independently of the original ordinal page boundaries. */
    public Iterator<CatalogObjectMembership.Receipt> boundSdkMembers(
            Iterator<CatalogObjectMembership.Receipt> original, Runnable checkpoint) {
        Objects.requireNonNull(original);
        Objects.requireNonNull(checkpoint);
        if (memberCount > MAX_SDK_INVENTORY_OBJECTS) {
            throw new IllegalStateException("Paimon retained membership exceeds SDK limits");
        }
        return new Iterator<>() {
            private long bytes;
            @Override public boolean hasNext() { return original.hasNext(); }
            @Override public CatalogObjectMembership.Receipt next() {
                checkpoint.run();
                var receipt = original.next();
                bytes = chargeSdkIdentity(bytes, receipt);
                checkpoint.run();
                return receipt;
            }
        };
    }

    private static long chargeSdkIdentity(long previous, CatalogObjectMembership.Receipt receipt) {
        long charged = Math.addExact(previous, sdkIdentityBytes(receipt));
        if (charged > MAX_SDK_IDENTITY_BYTES) {
            throw new IllegalStateException("Paimon retained membership exceeds its identity budget");
        }
        return charged;
    }

    private static int utf8(String value) { return value.getBytes(StandardCharsets.UTF_8).length; }

    public PaimonRetainedPublication {
        Objects.requireNonNull(root);
        Objects.requireNonNull(revision);
        if (snapshot <= 0 || memberCount <= 0 || memberCount > MAX_FROZEN_MEMBERS
                || !Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(requestSha256)
                || !Sha256Digests.isSha256Hex(membershipSha256)) {
            throw new IllegalArgumentException("Invalid accepted Paimon publication evidence");
        }
    }

    /** Narrow durable locator; complete accepted membership and root are always restored by the authority. */
    public Reference reference() {
        return new Reference(root.deployment(), root.tenant(), root.tableUuid(), root.branch(), root.schema(),
                root.table(), root.scope().tableRoot(), root.schemaFingerprint(), revision, snapshot, fingerprint);
    }

    public record Reference(SourceCatalogDeployment deployment, String tenant, UUID tableUuid, String branch,
            String schema, String table, String tableRoot, String schemaFingerprint, UUID revision, long snapshot,
            String fingerprint) {
        private static final String PREFIX = "paimon-publication-v1:";

        public Reference {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(revision);
            if (!"main".equals(branch) || tenant == null || tenant.isBlank()
                    || schema == null || schema.isBlank() || table == null || table.isBlank()
                    || tableRoot == null || tableRoot.isBlank() || schemaFingerprint == null
                    || schemaFingerprint.isBlank() || snapshot <= 0 || !Sha256Digests.isSha256Hex(fingerprint)) {
                throw new IllegalArgumentException("Invalid Paimon retained publication reference");
            }
            StorageObjectScope.canonical(URI.create(tableRoot).getScheme(), tableRoot);
            if (tableRoot.endsWith("/")) throw new IllegalArgumentException("Expected an exact table directory");
        }

        /** Persist in the existing source read identity; this token alone grants no read authority. */
        public String readIdentity() {
            return PREFIX + revision + ":" + fingerprint;
        }

        /** Return only the indexed locator from a canonical read identity, never a read authorization. */
        static UUID revisionFromReadIdentity(String readIdentity) {
            return locator(readIdentity).revision();
        }

        public record Locator(UUID revision, String fingerprint) {}

        public static Locator locator(String readIdentity) {
            if (readIdentity == null || !readIdentity.startsWith(PREFIX)) {
                throw new IllegalArgumentException("Expected a retained publication identity");
            }
            String[] parts = readIdentity.substring(PREFIX.length()).split(":", -1);
            if (parts.length != 2 || !Sha256Digests.isSha256Hex(parts[1])) {
                throw new IllegalArgumentException("Invalid retained publication identity");
            }
            UUID revision = UUID.fromString(parts[0]);
            if (!revision.toString().equals(parts[0])) {
                throw new IllegalArgumentException("Noncanonical retained publication identity");
            }
            return new Locator(revision, parts[1]);
        }

        /** Reconstruct the exact locator using the separately retained physical and deployment identities. */
        public static Reference fromReadIdentity(SourceCatalogDeployment deployment, String tenant, UUID tableUuid,
                String schema, String table, String tableRoot, String schemaFingerprint, long snapshot,
                String readIdentity) {
            if (readIdentity == null || !readIdentity.startsWith(PREFIX)) {
                throw new IllegalArgumentException("Expected a retained publication identity");
            }
            String[] parts = readIdentity.substring(PREFIX.length()).split(":", -1);
            if (parts.length != 2) throw new IllegalArgumentException("Invalid retained publication identity");
            var reference = new Reference(deployment, tenant, tableUuid, "main", schema, table, tableRoot,
                    schemaFingerprint, UUID.fromString(parts[0]), snapshot, parts[1]);
            if (!reference.readIdentity().equals(readIdentity)) {
                throw new IllegalArgumentException("Noncanonical retained publication identity");
            }
            return reference;
        }
    }

    /** Stable physical root identity; logical names are checked but never sufficient. */
    public record Root(SourceCatalogDeployment deployment, String tenant, UUID tableUuid, String branch,
            String schema, String table, CatalogObjectMembership.Scope scope,
            long schemaId, String schemaFingerprint) {
        public Root {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(scope);
            if (!"main".equals(branch) || tenant == null || tenant.isBlank()
                    || schema == null || schema.isBlank() || table == null || table.isBlank()
                    || schemaId < 0 || schemaFingerprint == null || schemaFingerprint.isBlank()) {
                throw new IllegalArgumentException("Incomplete Paimon retained root");
            }
        }

        /** Structural scope only. The accepted publication and each schema receipt must still be checked. */
        public boolean followsOriginal(Root original) {
            return schemaId == 1 && original.schemaId == 0 && scope.tableRoot().startsWith("s3://")
                    && !schemaFingerprint.equals(original.schemaFingerprint)
                    && original.equals(new Root(deployment, tenant, tableUuid, branch, schema, table,
                            scope, 0, original.schemaFingerprint));
        }
    }
}
