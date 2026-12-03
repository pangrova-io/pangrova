package org.pangrova.worker.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.Function;
import java.util.function.LongConsumer;

/** Test-only seam for composing the real private worker reader with accepted catalog/SDK fixtures. */
public final class PaimonRetainedWorkerReadFixture {
    private PaimonRetainedWorkerReadFixture() {}

    public static byte[] read(TaskRequest task, PaimonRetainedFileRead retained, long offset, int length,
            Function<StorageType, ObjectStoreAccessorProvider> stores, LongConsumer reserve, Runnable checkpoint)
            throws IOException {
        try (var reader = ExactSourceFileReader.openRetainedPaimon(task, 0, retained, reserve, checkpoint, stores,
                System::currentTimeMillis)) {
            var output = ByteBuffer.allocate(length);
            reader.readAt(offset, length, output);
            if (output.position() != length) throw new IOException("Incomplete private retained file range");
            return output.array();
        }
    }
}
