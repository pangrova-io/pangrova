package org.pangrova.connector.lance.compaction;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;

import java.util.Locale;

/** Resolves the exact scoped table route under a separately admitted maintenance provider. */
final class LanceCompactionStorageRoute {
    private LanceCompactionStorageRoute() {}

    static boolean originalVersionedRoute(String warehouse, String tableLocation) {
        try {
            return supports(StorageObjectScope.requireRemoteProvider(warehouse), warehouse, tableLocation);
        } catch (IllegalArgumentException outsideOriginalWarehouse) {
            return false;
        }
    }

    static boolean supports(StorageType qualifiedProvider, String warehouse, String tableLocation) {
        try {
            if (StorageObjectScope.requireRemoteProvider(warehouse) != qualifiedProvider
                    || StorageObjectScope.requireRemoteProvider(tableLocation) != qualifiedProvider) {
                return false;
            }
            StorageObjectScope.contained(qualifiedProvider.name().toLowerCase(Locale.ROOT), warehouse, tableLocation);
            return true;
        } catch (IllegalArgumentException outsideOriginalWarehouse) {
            return false;
        }
    }
}
