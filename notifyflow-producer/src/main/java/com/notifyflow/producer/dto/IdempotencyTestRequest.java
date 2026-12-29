package com.notifyflow.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record IdempotencyTestRequest(

        @NotNull
        UUID eventId,

        @NotBlank
        @Size(max = 500)
        String message

) {
}