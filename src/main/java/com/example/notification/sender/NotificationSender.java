package com.example.notification.sender;

import com.example.notification.domain.Channel;
import com.example.notification.domain.NotificationEvent;

/** Strategy interface: one implementation per channel/provider. */
public interface NotificationSender {

    Channel channel();

    /**
     * @param idempotencyKey stable per (event, channel); pass it to the provider when it
     *                       supports idempotency keys so a crash-and-replay can't double-send.
     */
    void send(NotificationEvent event, String idempotencyKey);
}
