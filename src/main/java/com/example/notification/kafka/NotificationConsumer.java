package com.example.notification.kafka;

import com.example.notification.domain.NotificationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final NotificationProcessor processor;

    public NotificationConsumer(NotificationProcessor processor) {
        this.processor = processor;
    }

    /**
     * Non-blocking retries: failed records move to notification-events-retry-N topics with
     * exponential backoff, so one bad record never stalls the partition. Validation errors are
     * excluded from retry and go straight to the DLT.
     */
    @RetryableTopic(
            attempts = "${notification.retry.attempts}",
            backoff = @Backoff(
                    delayExpression = "${notification.retry.delay-ms}",
                    multiplierExpression = "${notification.retry.multiplier}",
                    maxDelayExpression = "${notification.retry.max-delay-ms}"),
            numPartitions = "${notification.partitions}",
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            exclude = IllegalArgumentException.class)
    @KafkaListener(topics = "${notification.topic}")
    public void handle(NotificationEvent event) {
        log.info("Received event {} for user {}", event.eventId(), event.userId());
        processor.process(event);
    }

    @DltHandler
    public void dead(NotificationEvent event) {
        processor.onExhausted(event);
    }
}
