package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundSqlSessionRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.SessionOperation;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.CharBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/** Exact parsed original HTTP SQL session request, distinct from any bearer identity or storage authority. */
final class SqlSessionForegroundRequests {
    private static final String DOMAIN = "PANGROVA-FOREGROUND-SQL-SESSION-REQUEST-V17\0";

    private SqlSessionForegroundRequests() {}

    static ForegroundSqlSessionRequest open(SqlSessionState.Owner owner, SqlSessionState.Open open) {
        return request(owner, SessionOperation.OPEN, out -> {
            text(out, open.keyDigest());
            out.writeLong(open.lifetimeMillis());
            Map<String, String> properties = new TreeMap<>(open.properties());
            out.writeInt(properties.size());
            for (var property : properties.entrySet()) {
                text(out, property.getKey());
                text(out, property.getValue());
            }
        });
    }

    static ForegroundSqlSessionRequest activeHead(SqlSessionState.Owner owner, UUID session) {
        return request(owner, SessionOperation.ACTIVE_HEAD, out -> uuid(out, session));
    }

    static ForegroundSqlSessionRequest assignmentReceipt(SqlSessionState.Owner owner, SqlSessionState.ReceiptKey key) {
        return request(owner, SessionOperation.ASSIGNMENT_RECEIPT, out -> {
            uuid(out, key.sessionId());
            text(out, key.operationId());
        });
    }

    static ForegroundSqlSessionRequest close(SqlSessionState.Owner owner, UUID session) {
        return request(owner, SessionOperation.CLOSE, out -> uuid(out, session));
    }

    private static ForegroundSqlSessionRequest request(SqlSessionState.Owner owner, SessionOperation operation,
            RequestWriter writer) {
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            out.write(DOMAIN.getBytes(StandardCharsets.US_ASCII));
            text(out, owner.tenantId());
            text(out, owner.principal());
            text(out, operation.name());
            writer.write(out);
            return new ForegroundSqlSessionRequest(owner.tenantId(), owner.principal(), operation,
                    Sha256Digests.sha256Hex(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new IllegalArgumentException("Cannot bind parsed original SQL session request", impossible);
        }
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        var encoded = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(value));
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    @FunctionalInterface
    private interface RequestWriter {
        void write(DataOutputStream out) throws IOException;
    }
}
