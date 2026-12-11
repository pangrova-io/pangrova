package org.pangrova.security.codec.authorization;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.enums.Privilege;

import java.io.IOException;
import java.util.Arrays;
import java.util.Set;

/** Canonical original foreground CREATE evidence, deliberately incompatible with the ordinary DML receipt codec. */
@org.pangrova.common.api.annotation.Internal
public final class OriginalCreateAuthorizationReceiptCodec {
    public static final String MODE = "CREATE_TABLE";
    private static final String DOMAIN = "pangrova-original-create-table-v1";
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> FIELDS = Set.of("domain", "privilege", "catalog", "schema", "table",
            "schemaSha256", "generatedColumnsSha256", "statementSha256");
    private static final int MAX_BYTES = 8192;

    private OriginalCreateAuthorizationReceiptCodec() {}

    /** Encode the admitted ordinary CREATE declaration and original statement digest. */
    public static WriteAuthorizationReceipt encode(WriteDeclarationSnapshot declaration, String statementSha256) {
        if (declaration.hasGeneratedColumns() || !Sha256Digests.isSha256Hex(statementSha256)) {
            throw new IllegalArgumentException("Original CREATE requires its exact ordinary declaration and statement");
        }
        try {
            var fields = MAPPER.createObjectNode();
            fields.put("domain", DOMAIN);
            fields.put("privilege", Privilege.CREATE_TABLE.name());
            fields.put("catalog", declaration.table().catalog());
            fields.put("schema", declaration.table().schema());
            fields.put("table", declaration.table().table());
            fields.put("schemaSha256", declaration.schemaSha256());
            fields.put("generatedColumnsSha256", declaration.generatedColumnsSha256());
            fields.put("statementSha256", statementSha256);
            byte[] wire = MAPPER.writeValueAsBytes(fields);
            if (wire.length > MAX_BYTES) throw new IllegalArgumentException("Original CREATE receipt is too large");
            return new WriteAuthorizationReceipt(wire, declaration);
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original CREATE receipt", impossible);
        }
    }

    public record Decoded(WriteAuthorizationReceipt receipt, String statementSha256) {}

    /** Reopen only the canonical original CREATE evidence. */
    public static Decoded decode(byte[] wire) {
        if (wire == null || wire.length == 0 || wire.length > MAX_BYTES) {
            throw new IllegalArgumentException("Expected bounded original CREATE receipt");
        }
        try {
            var fields = MAPPER.readTree(wire);
            var names = new java.util.HashSet<String>();
            if (!fields.isObject()) throw new IllegalArgumentException("Expected original CREATE receipt");
            fields.fieldNames().forEachRemaining(names::add);
            if (!names.equals(FIELDS) || !FIELDS.stream().allMatch(name -> fields.get(name).isTextual())
                    || !DOMAIN.equals(fields.get("domain").textValue())
                    || !Privilege.CREATE_TABLE.name().equals(fields.get("privilege").textValue())) {
                throw new IllegalArgumentException("Expected exact original CREATE privilege and declaration");
            }
            var declaration = new WriteDeclarationSnapshot(
                    new QualifiedTableName(fields.get("catalog").textValue(), fields.get("schema").textValue(),
                            fields.get("table").textValue()), fields.get("schemaSha256").textValue(),
                    fields.get("generatedColumnsSha256").textValue(), false);
            String statement = fields.get("statementSha256").textValue();
            var receipt = encode(declaration, statement);
            if (!Arrays.equals(wire, receipt.authorizationScope())) {
                throw new IllegalArgumentException("Original CREATE receipt is not canonical");
            }
            return new Decoded(receipt, statement);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Invalid original CREATE receipt", invalid);
        }
    }
}
