package org.pangrova.coordinator.exception;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** A permanent CDC contract mismatch detected before connector allocation or task dispatch. */
public final class UnsupportedCdcTargetException extends PangrovaException {
    public UnsupportedCdcTargetException(String message) {
        super(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION, message);
    }
}
