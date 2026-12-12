package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergCompactionSpoolTest {
    private static final long MIB = 1024 * 1024;

    @Test
    void ordinaryWorkerMaximaAndOwnerBudgetAreOnlyCeilings() {
        long configuredWorker = 4096 * MIB;
        long sdkMaximum = IcebergReservedFileIO.Limits.boundedSpool(configuredWorker, configuredWorker);
        assertThat(sdkMaximum).isEqualTo(1024 * MIB);
        var local = new IcebergReservedFileIO.Limits(sdkMaximum, sdkMaximum, 4096, 2);
        var task = local.forGrant(4 * MIB);
        assertThat(task.fileBytes()).isEqualTo(4 * MIB);
        assertThat(task.spoolBytes()).isEqualTo(4 * MIB);
        assertThat(task.windowBytes()).isEqualTo(4096);
        assertThat(task.readStreams()).isEqualTo(2);
        assertThat(local.spoolBytes()).isEqualTo(sdkMaximum);
    }

    @Test
    void nativeSdkDraftsDoNotConsumeTheSeparateVeloxSpillBudget() {
        long sdkOnly = IcebergReservedFileIO.Limits.boundedSpool(4096 * MIB, 3 * MIB);
        var local = new IcebergReservedFileIO.Limits(MIB, sdkOnly, 8192, 1);
        var task = local.forGrant(67 * MIB);
        assertThat(task.fileBytes()).isEqualTo(MIB);
        assertThat(task.spoolBytes()).isEqualTo(3 * MIB);
        assertThat(IcebergReservedFileIO.Limits.boundedSpool(4096 * MIB, 0)).isZero();
    }
}
