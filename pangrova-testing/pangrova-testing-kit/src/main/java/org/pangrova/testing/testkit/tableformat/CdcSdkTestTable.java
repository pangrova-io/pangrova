package org.pangrova.testing.testkit.tableformat;

import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.plugin.Connector;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/** Neutral test-only contract for a real format SDK table and an independent snapshot oracle. */
public interface CdcSdkTestTable {
    Map<String, String> configuration();

    ConnectorStorageContract storageContract();

    Connector openConnector(String name);

    long initialize() throws Exception;

    long latestSnapshot() throws Exception;

    OptionalLong publishedSnapshot(String fingerprint) throws Exception;

    List<String> rows(long snapshot) throws Exception;
}
