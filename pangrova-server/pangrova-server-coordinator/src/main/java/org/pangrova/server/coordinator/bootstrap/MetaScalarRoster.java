package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedScalarInput;
import org.pangrova.metastore.client.IcebergInputReader;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** Strict shape of a finite, signed, delete-free scalar input. It does not discover provider objects. */
record MetaScalarRoster(
        MetadataReceipt list, List<MetadataReceipt> manifests, Map<String, MetadataReceipt> data) {
    static Optional<MetaScalarRoster> select(
            IcebergInputReader.Input input, MetaIcebergOriginals objects) {
        var root = URI.create(input.table().location());
        var data = new TreeMap<String, MetadataReceipt>();
        var manifests = new ArrayList<MetadataReceipt>();
        var seen = new HashSet<String>();
        seen.add(objects.metadata().uri());
        MetadataReceipt list = null;
        if (input.members().size() > ManagedScalarInput.MAX_ORIGINAL_MEMBERS
                || input.members().size() < 3) return Optional.empty();
        for (var member : input.members()) {
            var r = member.object().revision();
            if (r.provider() != input.metadata().provider()
                    || !r.scopeSha256().equals(input.metadata().scopeSha256()))
                return Optional.empty();
            var physical = root.getScheme() + "://" + root.getRawAuthority() + "/" + r.objectKey();
            var uri =
                    StorageObjectScope.object(root.getScheme(), input.table().location(), physical);
            var receipt = new MetadataReceipt(uri, r, member.object().contentSha256());
            MetaIcebergOriginals.requireReceipt(objects.directory(), objects.route(), receipt);
            if (!seen.add(uri)) throw new SecurityException("Duplicate original scalar object");
            switch (member.kind()) {
                case DELETE -> {
                    return Optional.empty();
                }
                case MANIFEST_LIST -> {
                    if (list != null) return Optional.empty();
                    list = receipt;
                }
                case MANIFEST -> manifests.add(receipt);
                case DATA -> {
                    if (r.sizeBytes() > ManagedScalarInput.MAX_FILE_BYTES) return Optional.empty();
                    data.put(uri, receipt);
                }
            }
        }
        return list == null || manifests.isEmpty() || data.isEmpty()
                ? Optional.empty()
                : Optional.of(new MetaScalarRoster(list, List.copyOf(manifests), Map.copyOf(data)));
    }
}
