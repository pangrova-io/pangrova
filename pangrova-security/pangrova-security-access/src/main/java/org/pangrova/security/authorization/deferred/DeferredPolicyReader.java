package org.pangrova.security.authorization.deferred;

import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.authorization.DeferredSubjectContext;
import org.pangrova.security.api.mask.ColumnMask;
import java.util.Objects;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.rowfilter.RowPolicy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Reads and renders current policy content without leaving the publication transaction. */
public final class DeferredPolicyReader<V, E extends Exception> {
    public interface Policies<V, E extends Exception> {
        List<RowPolicy> readRows(V view, TablePermission permission) throws E;
        List<ColumnMask> readMasks(V view, TablePermission permission) throws E;
    }

    private final Policies<V, E> current;

    /** Borrows a thread-safe reader; policy evaluation never owns its database transaction. */
    public DeferredPolicyReader(Policies<V, E> current) {
        this.current = Objects.requireNonNull(current, "current");
    }

    /** Restore only durable subject facts through the original deferred security owner. */
    @org.pangrova.common.api.annotation.Internal
    public static org.pangrova.security.api.identity.UserIdentity restorePrincipal(String principal, String tenant) {
        return DeferredSubjectContext.fromPrincipal(principal, tenant);
    }

    public PolicySnapshot observe(V view, String principal, Set<String> roles,
                                  TablePermission permission) throws E {
        return render(principal, roles, permission,
                () -> current.readRows(view, permission), () -> current.readMasks(view, permission));
    }

    /** Owner adapter supplies identity-bound masks while rendering stays in the security owner. */
    public static <E extends Exception> PolicySnapshot render(String principal, Set<String> roles,
            TablePermission permission, RowReader<E> rows, MaskReader<E> readMasks) throws E {
        // The principal is the persisted authenticated subject, not a maintenance identity.
        // Groups and ephemeral authentication attributes are deliberately not reconstructed.
        var subject = restorePrincipal(principal, null);
        var policies = rows.read();
        policies.stream().filter(policy -> policy.appliesTo(roles))
                .forEach(policy -> DeferredSubjectContext.requireStable(subject, policy.filterExpression()));
        var rowFilter = RowLevelSecurityFilter.renderPolicies(subject, roles, policies);
        if (permission.columns().isEmpty()) {
            return new PolicySnapshot(rowFilter, Map.of());
        }
        var byColumn = readMasks.read().stream()
                .collect(Collectors.groupingBy(ColumnMask::columnName));
        Map<String, Optional<String>> masks = new TreeMap<>();
        for (String column : permission.columns()) {
            var columnMasks = byColumn.getOrDefault(column, List.of());
            columnMasks.stream().filter(mask -> mask.appliesTo(roles) && !mask.isExempt(roles))
                    .forEach(mask -> DeferredSubjectContext.requireStable(subject, mask.maskExpression()));
            masks.put(column, ColumnMaskingProcessor.renderMasks(subject, roles, column, columnMasks));
        }
        return new PolicySnapshot(rowFilter, masks);
    }

    @FunctionalInterface
    public interface RowReader<E extends Exception> {
        List<RowPolicy> read() throws E;
    }

    @FunctionalInterface
    public interface MaskReader<E extends Exception> {
        List<ColumnMask> read() throws E;
    }

}
