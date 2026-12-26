package org.pangrova.common.client.query;

import org.pangrova.common.api.annotation.Experimental;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** Public typed property key identities: exact original components, never a dotted-name guess. */
@Experimental
public final class PublicQuerySettingKey {
    public static final String BRANCH_PREFIX = "branch.routing.";
    public static final String CONNECTOR_PREFIX = "connector.setting.";
    public static final int MAX_BRANCH_NAME_BYTES = 1024;
    private static final int MAX_COMPONENT_BYTES = 1024;
    private static final int BRANCH_TAG = 1;
    private static final int CONNECTOR_TAG = 2;
    private static final int BYTE_MASK = 0xff;

    private PublicQuerySettingKey() {}

    public record Table(String catalog, String schema, String table) {
        public Table {
            component(catalog);
            component(schema);
            component(table);
        }
        public String branchPropertyKey() {
            return BRANCH_PREFIX + encode(BRANCH_TAG, List.of(catalog, schema, table));
        }
    }

    public record CatalogSetting(String catalog, String setting) {
        public CatalogSetting {
            component(catalog);
            if (setting == null || !setting.matches("[a-z][a-z0-9_.-]{0,127}")) throw invalid();
        }
        public String propertyKey() { return CONNECTOR_PREFIX + encode(CONNECTOR_TAG, List.of(catalog, setting)); }
    }

    public static String requireBranchName(String name) {
        component(name);
        return name;
    }

    /** Decodes one canonical branch setting key with exact component boundaries. */
    public static Table branch(String key) {
        var values = decode(key, BRANCH_PREFIX, BRANCH_TAG, 3);
        var table = new Table(values.get(0), values.get(1), values.get(2));
        if (!table.branchPropertyKey().equals(key)) throw invalid();
        return table;
    }

    /** Decodes one canonical catalog-owned setting key. */
    public static CatalogSetting connector(String key) {
        var values = decode(key, CONNECTOR_PREFIX, CONNECTOR_TAG, 2);
        var setting = new CatalogSetting(values.get(0), values.get(1));
        if (!setting.propertyKey().equals(key)) throw invalid();
        return setting;
    }

    private static byte[] component(String value) {
        if (value == null || value.length() > MAX_COMPONENT_BYTES || value.isBlank()
                || value.codePoints().anyMatch(Character::isISOControl)) throw invalid();
        try {
            var encoded = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).encode(java.nio.CharBuffer.wrap(value));
            if (encoded.remaining() > MAX_COMPONENT_BYTES) throw invalid();
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            return bytes;
        } catch (CharacterCodingException malformed) {
            throw invalid();
        }
    }

    private static String encode(int tag, List<String> values) {
        var bytes = new ByteArrayOutputStream();
        bytes.write(tag);
        for (String value : values) {
            var raw = component(value);
            bytes.write(raw.length >>> 8);
            bytes.write(raw.length & BYTE_MASK);
            bytes.writeBytes(raw);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.toByteArray());
    }

    private static List<String> decode(String key, String prefix, int tag, int count) {
        Objects.requireNonNull(key);
        if (!key.startsWith(prefix)
                || key.length() > prefix.length() + (1 + count * (2 + MAX_COMPONENT_BYTES)) * 2) {
            throw invalid();
        }
        try {
            var bytes = ByteBuffer.wrap(Base64.getUrlDecoder().decode(key.substring(prefix.length())));
            if (!bytes.hasRemaining() || Byte.toUnsignedInt(bytes.get()) != tag) throw invalid();
            var values = new java.util.ArrayList<String>(count);
            for (int i = 0; i < count; i++) {
                if (bytes.remaining() < 2) throw invalid();
                int length = Short.toUnsignedInt(bytes.getShort());
                if (length == 0 || length > MAX_COMPONENT_BYTES || length > bytes.remaining()) throw invalid();
                var part = bytes.slice();
                part.limit(length);
                bytes.position(bytes.position() + length);
                values.add(StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT).decode(part).toString());
            }
            if (bytes.hasRemaining()) throw invalid();
            return List.copyOf(values);
        } catch (CharacterCodingException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid exact public query setting identity");
    }
}
