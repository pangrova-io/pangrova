package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;

/** A live ACL writer and independently enrolled Coordinator reader. */
final class ProfileGrantFixture implements AutoCloseable {
    private final HttpServer endpoint;
    final MetaFileFixture meta;

    ProfileGrantFixture(Path directory) throws Exception {
        meta = new MetaFileFixture(directory);
        try {
            endpoint = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            endpoint.start();
        } catch (IOException | RuntimeException failure) {
            meta.close();
            throw failure;
        }
        try {
            meta.startControlPlane(endpoint.getAddress().getPort());
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    boolean create(String name, String bucket) {
        return meta.profiles().createIfAbsent(new StorageProfile(name, StorageType.S3,
                bucket, "", "", "", Map.of(), Map.of()));
    }

    @Override
    public void close() throws Exception {
        try {
            meta.close();
        } finally {
            endpoint.stop(0);
        }
    }
}
