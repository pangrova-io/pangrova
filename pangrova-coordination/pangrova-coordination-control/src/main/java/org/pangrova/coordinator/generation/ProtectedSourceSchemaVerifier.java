package org.pangrova.coordinator.generation;

import io.substrait.proto.NamedStruct;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.Objects;
import java.util.Set;

/** Verifies exact historical source schema against the server-compiled scan, without reading rows. */
public final class ProtectedSourceSchemaVerifier {
    private final CatalogRegistry catalogRegistry;

    public ProtectedSourceSchemaVerifier(CatalogRegistry catalogRegistry) {
        this.catalogRegistry = Objects.requireNonNull(catalogRegistry, "catalogRegistry must not be null");
    }

    /** Checks that a protected source still matches the authorized relation. */
    public void verify(QualifiedTableName source, String snapshot, ConnectorSession session,
                AuthorizedRelation compiled) {
        if (!source.catalog().equals(session.getCatalog().orElse(null))
                || !source.schema().equals(session.getSchema().orElse(null))) {
            throw invalid("Protected source connector scope differs from the compiled source");
        }
        if (snapshot == null || snapshot.isBlank()) {
            throw invalid("Protected materialization requires one exact source snapshot token");
        }
        if (!compiled.sourceSchemaNames().equals(Set.of(source.toString()))) {
            throw invalid("Authenticated compiler did not provide one exact source scan schema");
        }
        byte[] expected = compiled.requireSourceSchema(source.toString());
        if (expected.length == 0) {
            throw invalid("Authenticated compiler did not provide one exact source scan schema");
        }
        var metadata = catalogRegistry.getCatalog(source.catalog()).getMetadata(session);
        var current = metadata.getTableHandle(session, new SchemaTableName(source.schema(), source.table()));
        if (current == null) {
            throw invalid("Protected source table no longer exists");
        }
        var pinned = current.withTimeTravelSnapshot(snapshot);
        if (pinned == current) {
            throw invalid("Protected source connector did not bind the exact historical snapshot");
        }
        var historical = metadata.getTableMetadata(session, pinned);
        var currentSchema = metadata.getTableMetadata(session, current);
        if (!historical.table().equals(new SchemaTableName(source.schema(), source.table()))
                || historical.typedColumns().isEmpty()
                || historical.columns().size() != historical.typedColumns().size()
                || !historical.typedColumns().equals(currentSchema.typedColumns())) {
            throw invalid("Protected source historical schema is absent or differs from its table identity");
        }
        compareSchema(expected, historical);
    }

    /** Verifies the exact historical declaration already bound by this protected compilation. */
    public static void verifySelected(QualifiedTableName source,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection, AuthorizedRelation compiled) {
        if (!compiled.sourceSchemaNames().equals(Set.of(source.toString()))) {
            throw invalid("Authenticated compiler did not provide one exact source scan schema");
        }
        verifySelectedMember(source, selection, compiled.requireSourceSchema(source.toString()));
    }

    /** Reuses the same exact declaration check for an independently enrolled member of a version vector. */
    public static void verifySelectedMember(QualifiedTableName source,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection, byte[] expected) {
        var historical = selection.declaration().metadata();
        if (expected == null || expected.length == 0
                || selection.declaration().declarationEvidence()
                        != org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT
                || !historical.table().equals(new SchemaTableName(source.schema(), source.table()))
                || historical.typedColumns().isEmpty()
                || historical.columns().size() != historical.typedColumns().size()) {
            throw invalid("Protected source lacks one exact selected historical declaration");
        }
        compareSchema(expected, historical);
    }

    private static void compareSchema(byte[] expected,
            org.pangrova.connector.api.metadata.table.ConnectorTableMetadata historical) {
        try {
            NamedStruct input = NamedStruct.parseFrom(expected);
            NamedStruct actual = NativeDatasetSchemaCompiler.compile(historical.typedColumns()).schema();
            if (!input.equals(actual)) {
                throw invalid("Protected source historical schema differs from the authenticated compiled scan; "
                        + "rebuild a definition against a compatible snapshot");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw invalid("Authenticated compiler returned an invalid source schema");
        }
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
