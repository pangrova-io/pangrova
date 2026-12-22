package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Collectors;

/** Registers only newly written owned objects; exact old members are later attached by their original receipts. */
final class JdbcLanceCompactionCandidate {
    private JdbcLanceCompactionCandidate() {}

    static PreparedSourcePublication prepare(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, LanceCompactionVerifiedClosure.Result proof) throws SQLException {
        var receipts = proof.finalMetadata();
        var originals = reservation.baseSnapshot().orElseThrow();
        var observed = proof.observation();
        var reference = new AcceptedSourceSnapshot(deployment, originals.tenant(), originals.tableId(),
                originals.generation(), originals.datasetUri(), observed.version(), reservation.manifestRelativePath(),
                HexFormat.of().parseHex(receipts.manifest().sha256()), originals.schemaSha256(),
                receipts.manifest().revision().sizeBytes(), originals.namingScheme(), reservation.fingerprint(),
                deployment.revision(), reservation.exactRevisionScopeSha256());
        var owned = ownedObjects(reference.datasetUri(), proof);
        byte[] objectsSha = SourceObjectPage.digest(owned);
        var prepared = new PreparedSourcePublication(reference, observed.rows(), owned.size(), objectsSha,
                originals.membershipId());
        for (int begin = 0, page = 0; begin < owned.size(); page++) {
            int end = Math.min(owned.size(), begin + SourceObjectPage.MAX_PAGE_OBJECTS);
            var members = owned.subList(begin, end);
            var cursor = begin == 0 ? "" : owned.get(begin - 1).relativePath();
            JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                    new SourceObjectPage(page, cursor, members, SourceObjectPage.digest(members), end == owned.size()));
            begin = end;
        }
        return prepared;
    }

    private static List<SourceObjectPage.ObjectReference> ownedObjects(String root,
            LanceCompactionVerifiedClosure.Result proof) {
        var generated = proof.observation().generated().stream().map(Required::uri)
                .collect(Collectors.toCollection(HashSet::new));
        // The SDK observation counts only DATA files. The reconciled successor index also
        // belongs to this publication and needs its own SOURCE rows before receipt admission.
        proof.indexed().ifPresent(index -> {
            for (var member : index.indexMembers()) {
                if (!generated.add(member.uri())) {
                    throw new IllegalStateException("Lance successor index aliases another generated object");
                }
            }
        });
        var output = new ArrayList<SourceObjectPage.ObjectReference>();
        output.add(object(root, proof.finalMetadata().manifest()));
        output.add(object(root, proof.finalMetadata().transaction()));
        for (var receipt : proof.members()) {
            if (generated.remove(receipt.uri())) output.add(object(root, receipt));
        }
        if (!generated.isEmpty()) throw new IllegalStateException("Lance compaction lost generated objects");
        output.sort(Comparator.comparing(SourceObjectPage.ObjectReference::relativePath));
        return List.copyOf(output);
    }

    private static SourceObjectPage.ObjectReference object(String root, ExactReceipt receipt) {
        String prefix = root + "/";
        if (!receipt.uri().startsWith(prefix)) {
            throw new IllegalArgumentException("Lance compaction output belongs to another source");
        }
        return new SourceObjectPage.ObjectReference(receipt.uri().substring(prefix.length()),
                receipt.revision().sizeBytes(), SourceObjectPurpose.SOURCE);
    }
}
