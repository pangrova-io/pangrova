package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot.Member;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Scope;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** One immutable SDK membership for the selected read and the original compaction parent. */
record MetaIcebergMembers(String digest, Map<String, Receipt> members) {
    MetaIcebergMembers {
        members = Map.copyOf(members);
    }

    static MetaIcebergMembers signed(Input input) {
        if (input.signedRosterSha256().isEmpty() || input.members().isEmpty()) {
            throw new SecurityException("No signed Iceberg file roster");
        }
        var scope = new Scope(input.metadata().scopeSha256(), input.table().location());
        var members = new TreeMap<String, Receipt>(Utf8Order::compareUnsigned);
        var uri = input.table().metadataLocation();
        members.put(uri, metadata(input, scope));
        var bucket = URI.create(scope.tableRoot()).resolve("/").toASCIIString();
        for (var member : input.members()) {
            var object = member.object();
            String path = bucket + object.revision().objectKey();
            var receipt = new CatalogObjectMembership.ExactReceipt(path, object.revision(),
                    object.contentSha256()).toMembershipReceipt(scope);
            if (members.putIfAbsent(path, receipt) != null) {
                throw new IllegalStateException("Duplicate managed Iceberg member");
            }
        }
        var membership = CatalogObjectMembership.retained(scope, members.values().iterator());
        return new MetaIcebergMembers(membership.digest(scope), members);
    }

    static Receipt metadata(Input input, Scope scope) {
        return new CatalogObjectMembership.ExactReceipt(input.table().metadataLocation(), input.metadata(),
                input.metadataSha256()).toMembershipReceipt(scope);
    }

    Map<String, Member> exact(String root, String uri, ExactObjectRevision metadata, String sha256) {
        var scope = new Scope(metadata.scopeSha256(), root);
        var expected = new CatalogObjectMembership.ExactReceipt(uri, metadata, sha256).toMembershipReceipt(scope);
        if (!expected.equals(members.get(uri))) {
            throw new SecurityException("Iceberg metadata is not the selected original member");
        }
        var exact = new HashMap<String, Member>();
        members.forEach((location, receipt) -> {
            var revision = new ExactObjectRevision(metadata.provider(), receipt.namespaceId(),
                    URI.create(location).getRawPath().substring(1), receipt.version(), receipt.bytes());
            var original = new CatalogObjectMembership.ExactReceipt(location, revision, receipt.sha256());
            if (!receipt.equals(original.toMembershipReceipt(scope))) {
                throw new SecurityException("Iceberg file differs from its selected scope");
            }
            exact.put(location, new Member(revision, receipt.sha256()));
        });
        return Map.copyOf(exact);
    }
}
