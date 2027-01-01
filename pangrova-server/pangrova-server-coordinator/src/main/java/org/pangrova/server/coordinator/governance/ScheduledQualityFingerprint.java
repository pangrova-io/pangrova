package org.pangrova.server.coordinator.governance;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.TreeMap;

/** Length-framed identity of the original scheduled read, independent of tracing and map iteration. */
final class ScheduledQualityFingerprint {
    private ScheduledQualityFingerprint() {}

    static String of(ScheduledQualityTerm term, QualityReadRequest request, String sql, QuerySession session) {
        MessageDigest digest = Sha256Digests.sha256();
        field(digest, "pangrova-scheduled-quality-read-v2");
        field(digest, term.holder());
        field(digest, Long.toString(term.epoch()));
        field(digest, session.queryId());
        field(digest, session.tenantId());
        field(digest, session.userIdentity().principal());
        field(digest, Long.toString(request.ruleId()));
        field(digest, request.catalog());
        field(digest, request.schema());
        field(digest, request.table());
        field(digest, request.tableId().toString());
        field(digest, request.type().name());
        field(digest, request.expression());
        field(digest, sql);
        field(digest, Integer.toString(request.sources().size()));
        new TreeMap<>(request.sources()).forEach((name, source) -> {
            field(digest, name);
            field(digest, source.connectorId());
            field(digest, source.identity());
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void field(MessageDigest digest, String value) {
        if (value == null || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid scheduled quality read field");
        }
        Sha256Digests.updateUtf8Frame(digest, value);
    }
}
