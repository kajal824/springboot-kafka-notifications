package com.example.notification.kafka;

import com.example.notification.domain.Channel;
import com.example.notification.domain.NotificationEvent;
import com.example.notification.ledger.DeliveryLedger;
import com.example.notification.sender.NotificationSender;
import com.example.notification.sender.SenderRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class NotificationProcessor {

    private static final Logger log = LoggerFactory.getLogger(NotificationProcessor.class);

    private final SenderRegistry registry;
    private final DeliveryLedger ledger;

    public NotificationProcessor(SenderRegistry registry, DeliveryLedger ledger) {
        this.registry = registry;
        this.ledger = ledger;
    }

    /**
     * Per channel: record PENDING -> send -> record SENT. Channels already SENT are skipped, so a
     * retry after a partial failure only re-attempts what hasn't succeeded. If any channel fails
     * we throw, which routes the record to the next retry topic.
     */
    public void process(NotificationEvent event) {
        if (event.eventId() == null || event.userId() == null
                || event.channels() == null || event.channels().isEmpty()) {
            throw new IllegalArgumentException("Invalid event (needs eventId, userId, channels): " + event);
        }

        List<String> failures = new ArrayList<>();
        for (Channel channel : event.channels()) {
            Optional<NotificationSender> sender = registry.forChannel(channel);
            if (sender.isEmpty()) {
                log.warn("Channel {} disabled in this environment; skipping event {}", channel, event.eventId());
                continue;
            }
            Optional<Long> claimed = ledger.begin(event, channel);
            if (claimed.isEmpty()) {
                log.info("Event {} already SENT on {}; skipping duplicate", event.eventId(), channel);
                continue;
            }
            long recordId = claimed.get();
            try {
                sender.get().send(event, event.eventId() + ":" + channel);
                ledger.markSent(recordId);
            } catch (Exception e) {
                ledger.markFailed(recordId, String.valueOf(e.getMessage()));
                failures.add(channel + ": " + e.getMessage());
            }
        }
        if (!failures.isEmpty()) {
            throw new NotificationDeliveryException("Delivery failed for event " + event.eventId() + " -> " + failures);
        }
    }

    public void onExhausted(NotificationEvent event) {
        int updated = ledger.markDead(event);
        log.error("Event {} exhausted retries; {} delivery record(s) marked DEAD", event.eventId(), updated);
    }
}
