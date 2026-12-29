
package com.notifyflow.userservice.service;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.userservice.dto.CreateUserRequest;
import com.notifyflow.userservice.dto.UserResponse;
import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.entity.UserAccount;
import com.notifyflow.userservice.repository.OutboxEventRepository;
import com.notifyflow.userservice.repository.UserRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

@Service
public class UserRegistrationService {

    private final UserRepository userRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public UserRegistrationService(
            UserRepository userRepository,
            OutboxEventRepository outboxRepository,
            ObjectMapper objectMapper
    ) {
        this.userRepository = userRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public UserResponse register(CreateUserRequest request) {

        if (userRepository.existsByEmail(request.email())) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Email already registered"
            );
        }

        // 1. Save business data
        UserAccount user = new UserAccount(
                request.fullName(),
                request.email()
        );

        user = userRepository.save(user);

        // 2. Create business event
        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "User registered: " + user.getEmail(),
                Instant.now()
        );

        // 3. Serialize event
        String payload;

        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (Exception exception) {
            throw new IllegalStateException(
                    "Unable to serialize outbox event",
                    exception
            );
        }

        // 4. Save event in the same transaction
        OutboxEvent outboxEvent = new OutboxEvent(
                "USER",
                user.getId(),
                RabbitMQConstants.USER_REGISTERED,
                RabbitMQConstants.DIRECT_EXCHANGE,
                RabbitMQConstants.USER_REGISTERED,
                payload
        );

        outboxRepository.save(outboxEvent);

        // 5. Both operations commit together
        return new UserResponse(
                user.getId(),
                user.getFullName(),
                user.getEmail(),
                user.getCreatedAt(),
                "User registered. Event stored in outbox."
        );
    }
}
