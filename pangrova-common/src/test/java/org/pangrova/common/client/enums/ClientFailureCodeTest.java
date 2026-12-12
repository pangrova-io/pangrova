package org.pangrova.common.client.enums;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Guards the boundary this catalog exists to establish: a client-originated code is its constant name,
 * and the client catalog never overlaps the Coordinator's domain codes.
 */
class ClientFailureCodeTest {

    @Test
    void wireValueIsTheConstantNameSoProducersCannotDrift() {
        for (ClientFailureCode code : ClientFailureCode.values()) {
            assertThat(code.code()).isEqualTo(code.name());
        }
    }

    @Test
    void everyReportedCodeResolvesBackToItsConstant() {
        for (ClientFailureCode code : ClientFailureCode.values()) {
            assertThat(ClientFailureCode.find(code.code())).contains(code);
        }
    }

    @Test
    void foreignValuesResolveToNoClientCode() {
        assertThat(ClientFailureCode.find(null)).isEqualTo(Optional.empty());
        assertThat(ClientFailureCode.find("")).isEqualTo(Optional.empty());
        assertThat(ClientFailureCode.find("NOT_A_CLIENT_CODE")).isEqualTo(Optional.empty());
        // The Coordinator's domain codes are relayed, never claimed by this side.
        assertThat(ClientFailureCode.find("AI-0001")).isEmpty();
    }

    /**
     * The two vocabularies are only safe while disjoint: a shared value would make a relayed server
     * failure look like a locally produced one, and the JDBC layer would reclassify the server's meaning.
     */
    @Test
    void clientCodesAndCoordinatorCodesAreDisjoint() {
        Set<String> domain = Arrays.stream(PangrovaErrorCode.values())
                .map(PangrovaErrorCode::getCode)
                .collect(Collectors.toUnmodifiableSet());
        assertThat(Arrays.stream(ClientFailureCode.values()).map(ClientFailureCode::code).collect(Collectors.toSet()))
                .doesNotContainAnyElementsOf(domain);
    }
}
