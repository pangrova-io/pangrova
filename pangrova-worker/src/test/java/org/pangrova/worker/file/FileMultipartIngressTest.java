package org.pangrova.worker.file;

import org.pangrova.common.exception.PangrovaException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The Worker and tenant bounds release exactly once, including after failed attempts. */
class FileMultipartIngressTest {
    @Test
    void twoIndependentTenantAndWorkerLimitsPermitRecoveryWithoutDoubleRelease() {
        var ingress = new FileMultipartIngress();
        var slots = new ArrayList<FileMultipartIngress.PartReservation>();
        for (int part = 0; part < FileMultipartIngress.MAX_WORKER_PARTS; part++) {
            slots.add(ingress.reserve("tenant-" + part / FileMultipartIngress.MAX_TENANT_PARTS));
        }
        assertThatThrownBy(() -> ingress.reserve("another")).isInstanceOf(PangrovaException.class);
        slots.get(0).close();
        slots.get(0).close();
        assertThatThrownBy(() -> ingress.reserve("tenant-1")).isInstanceOf(PangrovaException.class);
        var recovered = ingress.reserve("another");
        assertThatThrownBy(() -> ingress.reserve("third")).isInstanceOf(PangrovaException.class);
        recovered.close();
        slots.forEach(FileMultipartIngress.PartReservation::close);
        ingress.reserve("third").close();
    }
}
