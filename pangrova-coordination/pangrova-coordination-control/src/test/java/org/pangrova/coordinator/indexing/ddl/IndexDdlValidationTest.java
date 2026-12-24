package org.pangrova.coordinator.indexing.ddl;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.indexing.api.enums.IndexType;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexDdlValidationTest {
    @Test
    void rtreeDdlAcceptsOnlyTheOriginalTwoCoordinateAxes() {
        assertDoesNotThrow(() -> IndexDdlValidation.validateMultiColumnConstraints(
                IndexType.R_TREE, List.of("x", "y")));
        for (List<String> columns : List.of(List.of("x", "y", "time_ns"), List.<String>of(), List.of("x"))) {
            PangrovaException failure = assertThrows(PangrovaException.class,
                    () -> IndexDdlValidation.validateMultiColumnConstraints(IndexType.R_TREE, columns));
            assertEquals(PangrovaErrorCode.METADATA_INDEX_VALIDATION_ERROR, failure.getErrorCode());
            assertTrue(failure.getMessage().contains("requires exactly two coordinate columns"));
        }
    }
}
