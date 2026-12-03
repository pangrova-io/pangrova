package org.pangrova.common.client.metadata;

import java.util.List;

/** Exact logical catalog table identity shared by native and open-catalog clients. */
public record MetadataTableIdentifier(List<String> namespace, String name) {

    public MetadataTableIdentifier {
        namespace = List.copyOf(namespace);
    }
}
