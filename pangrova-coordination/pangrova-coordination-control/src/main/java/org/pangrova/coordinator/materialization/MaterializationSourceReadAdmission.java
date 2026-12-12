package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.enums.RetainedReadContract;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.exception.MaterializationException;

/** Retention acquisition is not sufficient to grant a source's Native CTAS execution path. */
final class MaterializationSourceReadAdmission {
    private MaterializationSourceReadAdmission() {}

    static void requireSource(SourceRef source, SourceSnapshotRef snapshot) {
        if (!source.connectorId().equals(snapshot.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Materialization snapshot belongs to another connector for " + source.canonicalName());
        }
        if (snapshot.isEmptySource()) {
            // A first commit can occur after describing the empty table. The ordinary Native
            // CTAS session only carries positive snapshot selectors, so omission would read latest.
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires an exact empty-source selection for " + source.canonicalName());
        }
        if (!snapshot.pinnable()) {
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires a retainable source for " + source.canonicalName());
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
