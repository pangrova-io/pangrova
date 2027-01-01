package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.security.api.authentication.AuthenticationRequest;
import java.util.Map;

/** Synthetic account of this independent LDAP test fixture, not a token or an issued proof. */
public final class PaimonPrivateFixtureIdentity {
    private PaimonPrivateFixtureIdentity() {}
    public static AuthenticationRequest login() {
        return new AuthenticationRequest(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD.toCharArray(),
                null, null, Map.of(), "127.0.0.1");
    }
}
