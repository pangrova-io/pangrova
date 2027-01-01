package org.pangrova.query.api.session;

import org.pangrova.common.api.annotation.Internal;

/**
 * An original, authority-owned statement identity. The server must still
 * validate the concrete typed proof against the accepted owner and original
 * Meta admission; this interface itself grants no permission.
 */
@Internal
public interface StatementAuthorityBinding {
    String queryId();
    String tenantId();
    String principal();
}
