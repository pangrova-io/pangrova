package org.pangrova.protocol.rest.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.List;

/**
 * Configuration for write tasks targeting external tables.
 */
public record WriteConfig(
    @JsonProperty("target_table") String targetTable,
    @JsonProperty("write_mode") String writeMode,
    @JsonProperty("partition_spec") List<String> partitionSpec,
    @JsonProperty("file_format") String fileFormat,
    @JsonProperty("target_file_size") long targetFileSize,
    @JsonProperty("output_binding_base64") String outputBindingBase64
) {

    public WriteConfig {
        partitionSpec = partitionSpec == null ? List.of() : List.copyOf(partitionSpec);
    }

    /** Decode the same coordinator-issued binding for placement and task construction. */
    public WriteOutputBinding decodeOutputBinding() {
        String encoded = outputBindingBase64;
        if (encoded == null || encoded.isBlank()) {
            throw new IllegalArgumentException(
                    "Write task requires a Coordinator-allocated output binding");
        }
        try {
            WriteOutputBinding binding = WriteOutputBinding.parseFrom(
                    java.util.Base64.getDecoder().decode(encoded));
            if (binding.getBindingCase() == WriteOutputBinding.BindingCase.BINDING_NOT_SET) {
                throw new IllegalArgumentException("Write output binding is empty");
            }
            return binding;
        } catch (com.google.protobuf.InvalidProtocolBufferException
                | IllegalArgumentException failure) {
            throw new IllegalArgumentException("Invalid write output binding", failure);
        }
    }

}
