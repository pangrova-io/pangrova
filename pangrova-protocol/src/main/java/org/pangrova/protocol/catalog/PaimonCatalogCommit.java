package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;
import java.util.UUID;

/** Identity of an SDK commit callback. Grants no authority; contains no caller-supplied parent or object closure. */
public record PaimonCatalogCommit(String database, String table, String branch, UUID tableUuid,
        String fingerprint, String requestDigest, Long totalRows, Long deltaRows) {
    private static final int MAX_NAME = 255;

    public PaimonCatalogCommit {
        Objects.requireNonNull(tableUuid);
        if (totalRows != null && totalRows < 0 || !name(database) || !name(table) || !"main".equals(branch)
                || !Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(requestDigest)) {
            throw new IllegalArgumentException("Invalid Paimon catalog commit identity");
        }
    }

    private static boolean name(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_NAME && value.indexOf('\0') < 0;
    }
}
