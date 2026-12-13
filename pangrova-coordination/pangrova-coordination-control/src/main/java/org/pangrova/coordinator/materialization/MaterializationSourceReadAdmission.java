package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.RetainedReadContract;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.exception.MaterializationException;

/** Retention acquisition is not sufficient to grant a source's Native CTAS execution path. */
public final class MaterializationSourceReadAdmission {
    private MaterializationSourceReadAdmission() {}

    static void requireSource(SourceRef source, SourceSnapshotRef snapshot) {
        if (!source.connectorId().equals(snapshot.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Materialization snapshot belongs to another connector for " + source.canonicalName());
        }
        if (snapshot.isEmptySource()) {
            // Only the explicit empty-state path may consume this token. Numeric and
            // original retained paths must never interpret it as an implicit latest read.
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires an exact empty-source selection for " + source.canonicalName());
        }
        if (!snapshot.pinnable()) {
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires a retainable source for " + source.canonicalName());
        }
    }

    static String emptyIdentity(SourceRef source, SourceSnapshotRef snapshot) {
        if (!snapshot.isEmptySource() || !source.connectorId().equals(snapshot.connectorId())
                || !snapshot.pinnable()) {
            throw MaterializationException.capabilityUnavailable(
                    "Empty materialization source is not retainable: " + source.canonicalName());
        }
        String identity = snapshot.snapshotToken().substring(SourceSnapshotRef.EMPTY_TOKEN_PREFIX.length());
        if (identity.isBlank()) {
            throw MaterializationException.evidenceMismatch(
                    "Missing empty source identity for " + source.canonicalName());
        }
        return identity;
    }

    /**
     * Both CTAS schema derivation and the separately compiled protected INSERT must still select
     * the pinned empty state. Split enumeration consumes this immutable binding even if the first
     * commit arrives after validation. Never infer emptiness from a missing split or row count.
     */
    public static void verifyEmptySources(QuerySession session, PlannedQuery plan) {
        var expected = session.sourceSelection().emptySources();
        if (expected.isEmpty()) return;
        var observed = new java.util.HashSet<String>();
        for (var source : plan.splitSources()) {
            String key = PlanningSnapshotSelectors.tableKey(
                    source.catalogName(), source.schemaName(), source.tableName());
            String identity = expected.get(key);
            if (identity == null) continue;
            if (source.relationAuthority().relation().metadataKind().isPresent()
                    || source.readBinding().filter(binding -> binding.state() == ReadSnapshotState.EMPTY
                            && binding.sourceIdentity().equals(identity)).isEmpty()) {
                throw MaterializationException.evidenceMismatch("Empty source selection changed for " + key);
            }
            observed.add(key);
        }
        if (!observed.equals(expected.keySet())) {
            throw MaterializationException.evidenceMismatch("Compiled materialization omitted a pinned empty source");
        }
    }

    /** A connector's ordinary CTAS token must actually fit the Native numeric selector contract. */
    static long requireNumericCtas(SourceRef source, SourceSnapshotRef snapshot) {
        requireSource(source, snapshot);
        long selected;
        try {
            selected = Long.parseLong(snapshot.snapshotToken());
        } catch (NumberFormatException unsupported) {
            throw MaterializationException.capabilityUnavailable(
                    "Source requires a protected exact retained-source CTAS dispatch: " + source.canonicalName());
        }
        if (selected <= 0 || !Long.toString(selected).equals(snapshot.snapshotToken())) {
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires a positive canonical snapshot for " + source.canonicalName());
        }
        return selected;
    }

    /**
     * The durable V1 read-cohort representation remains specifically qualified.
     * A format declaration alone neither proves a held source nor admits a token.
     */
    static boolean supportsOriginalReadContract(SourceRef source, SourceProvider provider) {
        return source.connectorId().equals(provider.connectorId())
                && provider.originalRetainedReadContract().filter(contract ->
                        contract == RetainedReadContract.ORIGINAL_ICEBERG_ROLE_HOLDS_V1
                                && contract.owns(source.connectorId())).isPresent();
    }

    static void requireOriginalReadContract(SourceRef source, SourceProvider provider) {
        if (!source.connectorId().equals(provider.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Retained FULL provider does not own source " + source.canonicalName());
        }
        if (!supportsOriginalReadContract(source, provider)) {
            throw MaterializationException.capabilityUnavailable(
                    "Source does not declare the qualified original retained execution contract: "
                            + source.canonicalName());
        }
    }

    /** Only a positively qualified retained dispatch may carry a connector-owned opaque token. */
    static void requireOriginalRetainedCtas(SourceRef source, SourceSnapshotRef snapshot, SourceProvider provider) {
        requireSource(source, snapshot);
        requireOriginalReadContract(source, provider);
        var capabilities = provider.capabilities(source);
        capabilities.requireCompatibleVersion();
        if (!capabilities.snapshotPin() || !provider.recognizesExactReadToken(snapshot)) {
            throw MaterializationException.capabilityUnavailable(
                    "Original retained FULL requires an exact releasable source");
        }
    }
}
