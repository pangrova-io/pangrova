package org.pangrova.testing.integration.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

/** Same official Paimon and catalog oracle for file-backed and provider-wire fixtures. */
interface PaimonSdkStorageProbe {
    StorageType storageType();
    ObjectStoreAccessorProvider provider();
    void replaceCurrent(ObjectLocation location) throws Exception;
    AutoCloseable withdrawRevision(ObjectLocation location, ExactObjectRevision receipt) throws Exception;
    int puts();
    int ranges();
}
