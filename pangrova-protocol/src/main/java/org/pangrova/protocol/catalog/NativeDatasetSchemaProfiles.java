package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;

/** Canonical projection of the connector-owned explicit Native schema profile. */
public final class NativeDatasetSchemaProfiles {
    private NativeDatasetSchemaProfiles() {}

    /** Encodes the exact connector-owned schema profile without implying execution permission. */
    public static LanceDatasetSchemaProfile encode(NativeDatasetSchemaProfile profile) {
        return switch (profile) {
            case STANDARD -> LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD;
            case REALTIME_EVENT -> LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT;
            case ORDINARY_VECTOR -> LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_ORDINARY_VECTOR;
        };
    }
}
