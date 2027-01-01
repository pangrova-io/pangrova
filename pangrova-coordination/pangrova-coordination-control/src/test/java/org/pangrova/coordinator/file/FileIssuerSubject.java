package org.pangrova.coordinator.file;

import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.tenant.TenantResolver;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** Fixed membership for issuer tests. Grants remain the responsibility of each test's access control. */
public final class FileIssuerSubject implements FileSpaceAuthority {
    private final TenantResolver memberships;

    public FileIssuerSubject() {
        var tenants = new InMemoryTenantStore();
        tenants.createTenant(new Tenant("tenant-a", "File issuer tests", TenantStatus.ACTIVE,
                new ResourceQuota(0, 0, 0, 0, 0, 0, 0, 0), List.of(), List.of(), "", Map.of(),
                Instant.EPOCH, "fixture"));
        tenants.addUserToTenant("tenant-a", "alice", TenantRole.MEMBER);
        memberships = new TenantResolver(tenants);
    }

    @Override
    public <T> T read(Supplier<T> operation) {
        return operation.get();
    }

    @Override
    public UserIdentity resolve(UserIdentity authenticated, FileSpace space) {
        var tenant = memberships.requireActiveTenant(authenticated);
        var attributes = new HashMap<>(authenticated.attributes());
        attributes.put("tenant_id", tenant);
        return new UserIdentity(authenticated.principal(), authenticated.groups(),
                attributes, authenticated.authenticatedAt());
    }
}
