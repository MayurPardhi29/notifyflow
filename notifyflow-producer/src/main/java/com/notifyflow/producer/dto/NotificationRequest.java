package com.notifyflow.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record NotificationRequest (

    @NotBlank(message = "Message cannot be empty")
    @Size(max = 500, message = "Message cannot exceed 500 characters")
    String message,

    @NotBlank(message = "Routing key is required")
    String routingKey
){}
