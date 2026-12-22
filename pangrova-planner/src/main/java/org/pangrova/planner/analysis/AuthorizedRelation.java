package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Immutable server-compiled relation; never constructed from client execution bytes.
 * Policy snapshots record compiler observations, not current authorization or an execution lease.
 * Consumers must still check current permissions and ownership before submission and publication.
 */
public record AuthorizedRelation(
        byte[] planBytes,
        List<SplitSourceDescriptor> sources,
        List<String> outputNames,
        List<String> outputTypeNames,
        String effectivePlanDigest,
        boolean splitIndependent,
        Map<String, byte[]> sourceSchemas,
        Map<String, PolicySnapshot> observedPolicies,
        AuthorizedStageGraph stageGraph) {

    public AuthorizedRelation {
        planBytes = Objects.requireNonNull(planBytes, "planBytes").clone();
        sources = List.copyOf(sources);
        outputNames = List.copyOf(outputNames);
        outputTypeNames = List.copyOf(outputTypeNames);
        Objects.requireNonNull(effectivePlanDigest, "effectivePlanDigest");
        sourceSchemas = copySchemas(sourceSchemas);
        observedPolicies = Map.copyOf(observedPolicies);
        Objects.requireNonNull(stageGraph, "stageGraph");
        if (planBytes.length == 0 || outputNames.size() != outputTypeNames.size()) {
            throw new IllegalArgumentException("Authorized relation has an invalid plan or output schema");
        }
    }

    @Override
    public byte[] planBytes() {
        return planBytes.clone();
    }

    @Override
    public Map<String, byte[]> sourceSchemas() {
        return copySchemas(sourceSchemas);
    }

    /** Returns immutable membership without cloning every serialized schema just to inspect its keys. */
    public Set<String> sourceSchemaNames() {
        return sourceSchemas.keySet();
    }

    /** Returns an isolated copy of exactly one authorized schema, never its sibling schemas. */
    public byte[] requireSourceSchema(String qualifiedName) {
        var schema = sourceSchemas.get(qualifiedName);
        if (schema == null) {
            throw new IllegalArgumentException("Missing authorized source schema: " + qualifiedName);
        }
        return schema.clone();
    }

    /** Exact, canonical SELECT obligations for deferred work derived from this protected compilation. */
    public List<TablePermission> requireReadPermissions() {
        Map<String, TablePermission> permissions = new TreeMap<>();
        for (var source : sources) {
            String id = source.qualifiedName();
            var policy = observedPolicies.get(id);
            var columns = Set.copyOf(source.tableColumns());
            if (columns.isEmpty() || columns.size() != source.tableColumns().size() || policy == null
                    || !columns.equals(policy.columnMasks().keySet()) || permissions.containsKey(id)) {
                throw new AuthorizationDeniedException("Missing or ambiguous compiled read policy for " + id);
            }
            var name = new QualifiedTableName(source.catalogName(), source.schemaName(), source.tableName());
            permissions.put(id, new TablePermission(name, columns, Privilege.SELECT,
                    AuthorizedReadMode.SECURITY_TRANSFORMED, policy));
        }
        if (permissions.isEmpty() || !permissions.keySet().equals(observedPolicies.keySet())) {
            throw new AuthorizationDeniedException("Compiled source set differs from observed read policies");
        }
        return List.copyOf(permissions.values());
    }

    private static Map<String, byte[]> copySchemas(Map<String, byte[]> schemas) {
        Map<String, byte[]> result = new HashMap<>();
        schemas.forEach((table, schema) -> result.put(table, schema.clone()));
        return Map.copyOf(result);
    }
}
