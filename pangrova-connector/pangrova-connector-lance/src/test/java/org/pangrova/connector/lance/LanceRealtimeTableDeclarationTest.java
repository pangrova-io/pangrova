package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcTargetKind;
import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LanceRealtimeTableDeclarationTest {
    @Test
    void exactSameColumnNamesAndTypesBecomeAnEventTableOnlyWithItsExplicitDeclaration() {
        var columns = RealtimeCdcEventSchema.columns().stream().map(column ->
                new LanceColumn(column.name(), column.type(),
                        PangrovaTypeConverter.toType(column.type()).getTypeSignature())).toList();
        assertThat(LanceRealtimeTableDeclaration.profile(Map.of(), columns))
                .isEqualTo(NativeDatasetSchemaProfile.STANDARD);
        assertThat(LanceRealtimeTableDeclaration.profile(
                Map.of(CdcTargetKind.PROPERTY, CdcTargetKind.EVENT_TABLE.name()), columns))
                .isEqualTo(NativeDatasetSchemaProfile.REALTIME_EVENT);
        assertThat(RealtimeCdcEventSchema.columns().stream().filter(RealtimeCdcEventSchema.Column::nullable)
                .map(RealtimeCdcEventSchema.Column::name).toList())
                .containsExactly("before_image", "after_image");
    }
}
