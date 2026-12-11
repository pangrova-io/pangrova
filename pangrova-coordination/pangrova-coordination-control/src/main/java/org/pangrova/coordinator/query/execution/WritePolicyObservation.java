package org.pangrova.coordinator.query.execution;
import org.pangrova.planner.analysis.DmlWriteTarget;
import org.pangrova.planner.analysis.GeneratedSynchronousInsertProof;
import org.pangrova.planner.substrait.CompiledScanSchemas;

import io.substrait.proto.NamedStruct;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier.ObservedPlan;
import org.pangrova.parser.api.ast.InsertStatement;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.dml.DeleteStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertOverwriteStatement;
import org.pangrova.parser.api.ast.statement.dml.InsertSelectStatement;
import org.pangrova.parser.api.ast.statement.dml.MergeStatement;
import org.pangrova.parser.api.ast.statement.dml.UpdateStatement;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Actual policy observations and original SQL actions from the single dispatched compilation. */
public record WritePolicyObservation(List<TablePermission> reads, Set<Privilege> writePrivileges,
                                     WriteDeclarationSnapshot declaration,
                                     Optional<GeneratedSynchronousInsertProof> synchronousInsert) {
    public WritePolicyObservation {
        reads = List.copyOf(reads);
        writePrivileges = Set.copyOf(writePrivileges);
        java.util.Objects.requireNonNull(declaration, "declaration");
        synchronousInsert = java.util.Objects.requireNonNull(synchronousInsert, "synchronousInsert");
        synchronousInsert.ifPresent(proof -> {
            if (!proof.declaration().equals(declaration)) {
                throw new IllegalArgumentException(
                        "Synchronous write observation differs from its compiled declaration");
            }
        });
        if (writePrivileges.isEmpty()) {
            throw new IllegalArgumentException("Original write actions are required");
        }
    }

    public WritePolicyObservation(List<TablePermission> reads, Set<Privilege> writePrivileges,
            WriteDeclarationSnapshot declaration) {
        this(reads, writePrivileges, declaration, Optional.empty());
    }

    static WritePolicyObservation capture(ObservedPlan observed, SqlCompiler compiler, Statement statement) {
        var input = observed.plan().observeWriteInput(compiler);
        var schemas = CompiledScanSchemas.extract(input.serialized().planBytes());
        if (!schemas.keySet().equals(observed.policies().keySet())) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Write source policy observations are incomplete");
        }
        var tables = new java.util.HashMap<String, QualifiedTableName>();
        for (var reference : observed.plan().tableReferences()) {
            var table = QualifiedTableName.resolve(reference);
            var previous = tables.putIfAbsent(table.toString(), table);
            if (previous != null && !previous.equals(table)) {
                throw new IllegalArgumentException("Ambiguous compiled source table identity");
            }
        }
        var logicalByPhysical = observed.plan().physicalToLogicalDynamicTables();
        List<TablePermission> reads = new ArrayList<>();
        schemas.forEach((name, bytes) -> {
            try {
                var schema = NamedStruct.parseFrom(bytes);
                var policies = observed.policies().get(name);
                // Policy masks are keyed by top-level SDK columns, unlike flattened nested schema names.
                Set<String> columns = policies.columnMasks().keySet();
                if (columns.isEmpty() || schema.getStruct().getTypesCount() != columns.size()) {
                    throw new org.pangrova.security.api.exception.AccessDeniedException(
                            "Write read columns lack exact policy evidence");
                }
                var scan = java.util.Objects.requireNonNull(tables.get(name));
                // A rewritten Dynamic Table scan defers to its logical identity, exactly as
                // a query read does; the physical generation is never an authorization subject.
                reads.add(new TablePermission(logicalByPhysical.getOrDefault(scan, scan), columns,
                        Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED, policies));
            } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
                throw new IllegalArgumentException("Compiled write schema is malformed", exception);
            }
        });
        var declaration = observed.plan().dmlWriteTarget().flatMap(DmlWriteTarget::declaration)
                .orElseThrow(() -> new org.pangrova.security.api.exception.AccessDeniedException(
                        "Write target lacks its compiled connector declaration"));
        return new WritePolicyObservation(reads, actions(statement), declaration,
                input.synchronousInsert());
    }

    private static Set<Privilege> actions(Statement statement) {
        if (statement instanceof InsertStatement || statement instanceof InsertSelectStatement
                || statement instanceof InsertOverwriteStatement) {
            return Set.of(Privilege.INSERT);
        }
        if (statement instanceof UpdateStatement) return Set.of(Privilege.UPDATE);
        if (statement instanceof DeleteStatement) return Set.of(Privilege.DELETE);
        if (statement instanceof MergeStatement merge) {
            Set<Privilege> actions = new HashSet<>();
            for (var clause : merge.clauses()) {
                actions.add(action(clause));
            }
            return Set.copyOf(actions);
        }
        throw new IllegalArgumentException("Original SQL statement is not a supported relational write");
    }

    private static Privilege action(MergeStatement.MergeClause clause) {
        if (clause instanceof MergeStatement.MergeClause.WhenMatchedUpdate) return Privilege.UPDATE;
        if (clause instanceof MergeStatement.MergeClause.WhenMatchedDelete) return Privilege.DELETE;
        if (clause instanceof MergeStatement.MergeClause.WhenNotMatchedInsert) return Privilege.INSERT;
        throw new IllegalArgumentException("Unsupported MERGE action");
    }
}
