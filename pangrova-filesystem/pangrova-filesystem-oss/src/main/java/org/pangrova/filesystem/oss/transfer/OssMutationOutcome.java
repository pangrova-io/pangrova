package org.pangrova.filesystem.oss.transfer;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.transport.RequestException;
import com.aliyun.sdk.service.oss2.transport.ResponseException;

/** Classifies only a genuine provider mutation whose original result may be unknown. */
public final class OssMutationOutcome {
    private static final int MAX_CAUSE_DEPTH = 16;
    private static final int SERVER_ERROR = 500;
    private static final int SERVER_ERROR_END = 600;

    private OssMutationOutcome() {}

    /** Returns whether a mutation failure requires observation instead of another write. */
    public static boolean isAmbiguous(RuntimeException failure) {
        if (Thread.currentThread().isInterrupted()) return false;
        var service = ServiceException.asCause(failure);
        if (service != null) {
            return service.statusCode() >= SERVER_ERROR && service.statusCode() < SERVER_ERROR_END;
        }
        boolean transport = false;
        boolean io = false;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++, cause = cause.getCause()) {
            if (cause instanceof InterruptedException) return false;
            transport |= cause instanceof RequestException || cause instanceof ResponseException;
            io |= cause instanceof IOException || cause instanceof TimeoutException;
        }
        return transport && io;
    }
}
