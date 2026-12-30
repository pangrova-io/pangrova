package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Enumerate the complete native physical row inventory, preserving the SDK's order and the original object receipts. */
final class MetaPaimonForegroundMembers {
    private MetaPaimonForegroundMembers() {}

    static List<PaimonRetainedFileRead> inspect(org.pangrova.protocol.catalog.PaimonCatalogFormat format,
            MetaPaimonParent parent, Selection selected, SourceCatalogDeclaration declaration,
            Map<String, String> properties, Runnable requireOriginal, Runnable checkpoint) {
        var files = new ArrayList<PaimonRetainedFileRead>();
        var ordinals = new java.util.HashSet<Long>();
        try {
            var actual = format.inspectPaged(parent.accepted(), parent.members().iterator(), parent::member,
                    properties, declaration, publication -> {
                        if (!parent.publication().equals(publication)) throw denied();
                        requireOriginal.run();
                    }, checkpoint, candidates -> {
                        for (var candidate : candidates) {
                            // Consumer receives every SDK page. Do not truncate, coalesce a logical merge, or reuse a member.
                            if (files.size() >= org.pangrova.protocol.catalog.PaimonReadTaskContract.MAX_ROSTER
                                    || candidate.ordinals().size() != 1 || !candidate.matchesFingerprint(declaration)
                                    || !ordinals.add(candidate.ordinal())) throw denied();
                            var member = parent.members().get(Math.toIntExact(candidate.ordinal()));
                            files.add(new PaimonRetainedFileRead(parent.publication(), candidate, member));
                        }
                    });
            var expected = selected.binding();
            if (files.isEmpty() || !actual.sourceIdentity().equals(expected.sourceIdentity())
                    || !actual.schemaIdentity().equals(expected.schemaIdentity())
                    || !actual.snapshotId().equals(expected.snapshotId())
                    || !actual.declaration().equals(expected.declaration())) throw denied();
            return List.copyOf(files);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CatalogBackendException("Interrupted while reading the exact Paimon snapshot", interrupted);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CatalogBackendException("Cannot inspect the exact Paimon snapshot", failure);
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Invalid, empty, or oversized Paimon physical member roster");
    }
}
