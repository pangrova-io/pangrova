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
            Map<String, String> properties, org.pangrova.protocol.catalog.PaimonInitialSchema seed, boolean foreground,
            java.util.function.Predicate<org.pangrova.protocol.catalog.PaimonOssLogicalReadSource> qualifiedOss,
            Runnable requireOriginal, Runnable checkpoint) {
        var files = new ArrayList<PaimonRetainedFileRead>();
        var ordinals = new java.util.HashSet<Long>();
        try {
            java.util.function.Consumer<org.pangrova.protocol.catalog.PaimonRetainedPublication> owner=publication -> {
                if(!parent.publication().equals(publication)) throw denied();
                requireOriginal.run();
            };
            java.util.function.Consumer<List<PaimonRetainedFileRead.Candidate>> visitor=candidates->{
                for(var candidate:candidates){
                    boolean logical=org.pangrova.protocol.source.ExactSourceReadContract.isPaimonLogicalRead(candidate.descriptor());
                    if((logical && !foreground) || (!logical && candidate.ordinals().size()!=1)
                            || !candidate.matchesFingerprint(declaration) || candidate.ordinals().isEmpty()
                            || candidate.ordinals().size()>org.pangrova.protocol.catalog.PaimonReadTaskContract.MAX_ROSTER-ordinals.size()) throw denied();
                    var members=new ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt>();
                    for(var ordinal:candidate.ordinals()){
                        if(ordinal<0 || ordinal>=parent.members().size() || !ordinals.add(ordinal)) throw denied();
                        members.add(parent.members().get(Math.toIntExact(ordinal)));
                    }
                    files.add(new PaimonRetainedFileRead(parent.publication(),candidate,members));
                }
            };
            var actual=foreground ? format.inspectForeground(parent.accepted(),parent.members().iterator(),parent::member,
                    properties,declaration,seed,qualifiedOss,owner,checkpoint,visitor)
                    :format.inspectPaged(parent.accepted(),parent.members().iterator(),parent::member,properties,declaration,owner,checkpoint,visitor);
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
