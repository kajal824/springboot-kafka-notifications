package com.example.notification.sender;

import com.example.notification.domain.Channel;
import com.example.notification.domain.NotificationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Stand-in provider. Swap for a real one (SES, Twilio, FCM...) behind the same interface. */
@Component
@ConditionalOnProperty(prefix = "notification.channels.push", name = "enabled", havingValue = "true", matchIfMissing = true)
public class LoggingPushSender implements NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(LoggingPushSender.class);

    @Override
    public Channel channel() {
        return Channel.PUSH;
    }

    @Override
    public void send(NotificationEvent event, String idempotencyKey) {
        log.info("[PUSH] user={} type={} title='{}' idempotencyKey={}",
                event.userId(), event.type(), event.title(), idempotencyKey);
    }
}
