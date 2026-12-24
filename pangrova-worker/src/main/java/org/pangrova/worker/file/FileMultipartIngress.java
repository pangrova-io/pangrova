package org.pangrova.worker.file;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

import java.util.HashMap;
import java.util.Map;

/** Admits bounded streaming parts before issuing provider I/O; no HTTP queue or file body is retained here. */
final class FileMultipartIngress {
    // Use at most one quarter of the 64-thread Worker HTTP pool for multipart upload parts.
    static final int MAX_WORKER_PARTS = 16;
    static final int MAX_TENANT_PARTS = 4;
    private int total;
    private final Map<String, Integer> byTenant = new HashMap<>();

    synchronized PartReservation reserve(String tenant) {
        int count = byTenant.getOrDefault(tenant, 0);
        if (total >= MAX_WORKER_PARTS || count >= MAX_TENANT_PARTS) {
            var error = PangrovaErrorCode.FILE_MULTIPART_PART_NOT_ADMITTED;
            throw new PangrovaException(error, error.getDescription());
        }
        byTenant.put(tenant, count + 1);
        total++;
        return new PartReservation(tenant);
    }

    final class PartReservation implements AutoCloseable {
        private final String tenant;
        private boolean released;

        private PartReservation(String tenant) {
            this.tenant = tenant;
        }

        @Override
        public void close() {
            synchronized (FileMultipartIngress.this) {
                if (!released) {
                    released = true;
                    total--;
                    byTenant.compute(tenant, (key, count) -> count == 1 ? null : count - 1);
                }
            }
        }
    }
}
