package com.example.notification.domain;

import java.util.Set;
import java.util.UUID;

/** Domain event published by upstream services. eventId is the idempotency key. */
public record NotificationEvent(
        UUID eventId,
        String userId,
        String type,
        Set<Channel> channels,
        String title,
        String body) {
}
