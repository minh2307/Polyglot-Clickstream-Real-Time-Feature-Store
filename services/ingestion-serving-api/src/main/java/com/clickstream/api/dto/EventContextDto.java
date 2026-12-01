package com.clickstream.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Size;

/**
 * Optional event context with PII-minimized fields.
 */
public record EventContextDto(
        @Valid DeviceDto device,
        @Valid UtmDto utm,
        @JsonProperty("page_path") @Size(max = 512) String pagePath,
        @JsonProperty("ip_hash") @Size(max = 128) String ipHash
) {
    public record DeviceDto(
            @Size(max = 64) String type,
            @Size(max = 64) String os
    ) {}

    public record UtmDto(
            @Size(max = 128) String source,
            @Size(max = 128) String campaign
    ) {}
}
