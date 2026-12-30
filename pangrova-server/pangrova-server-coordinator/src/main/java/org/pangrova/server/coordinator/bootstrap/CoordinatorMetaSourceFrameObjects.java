package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.time.Duration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.server.bootstrap.OriginalSourceFrameObjects;

/** The Coordinator may supply the original request and logical frame, never a Worker winner. */
final class CoordinatorMetaSourceFrameObjects {
    private CoordinatorMetaSourceFrameObjects() {}
    enum Role { LOGICAL, REQUEST }

    static TransferObject upload(byte[] content, String executionId, String taskId, Role role,
            ObjectLocation location, ObjectStoreAccessorProvider provider, Runnable requireLive,
            Duration maxIo) throws IOException {
        if (provider.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Source frame accessor differs from its configured route");
        }
        return OriginalSourceFrameObjects.upload(content, executionId, taskId,
                switch (role) {case LOGICAL -> OriginalSourceFrameObjects.Role.LOGICAL;
                    case REQUEST -> OriginalSourceFrameObjects.Role.REQUEST;},
                location, provider.accessor(location.profile()), requireLive, maxIo);
    }
}
