package org.pangrova.coordinator.file;

import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceAuthority;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Real immutable tenant facts shared by focused issuer tests; no business authorization is fabricated. */
public final class FileAuthorityTestFixture {
    private FileAuthorityTestFixture() {}

    public static JdbcFileSpaceAuthority provision(DataSource source) {
        var tenants = new JdbcTenantStore(source);

        tenants.createTenant(new Tenant("tenant-a", "File issuer tests", TenantStatus.ACTIVE,
                new ResourceQuota(0, 0, 0, 0, 0, 0, 0, 0), List.of(), List.of(), "", Map.of(),
                Instant.EPOCH, "fixture"));
        tenants.addUserToTenant("tenant-a", "alice", TenantRole.MEMBER);
        return new JdbcFileSpaceAuthority(source, tenants);
    }
}
