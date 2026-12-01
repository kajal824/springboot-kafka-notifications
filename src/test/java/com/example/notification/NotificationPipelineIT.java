package com.example.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.notification.domain.Channel;
import com.example.notification.domain.DeliveryStatus;
import com.example.notification.domain.NotificationEvent;
import com.example.notification.ledger.DeliveryRecord;
import com.example.notification.ledger.DeliveryRecordRepository;
import com.example.notification.sender.NotificationSender;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@SpringBootTest(properties = {
        "notification.channels.email.enabled=false",   // replaced by the controllable sender below
        "notification.retry.attempts=3",
        "notification.retry.delay-ms=100",
        "notification.retry.max-delay-ms=500"
})
class NotificationPipelineIT {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    static class ControllableEmailSender implements NotificationSender {
        final Map<UUID, AtomicInteger> failuresToInject = new ConcurrentHashMap<>();
        final Map<UUID, AtomicInteger> sendCalls = new ConcurrentHashMap<>();

        @Override public Channel channel() { return Channel.EMAIL; }

        @Override
        public void send(NotificationEvent e, String key) {
            sendCalls.computeIfAbsent(e.eventId(), k -> new AtomicInteger()).incrementAndGet();
            AtomicInteger remaining = failuresToInject.get(e.eventId());
            if (remaining != null && remaining.getAndDecrement() > 0) {
                throw new IllegalStateException("provider down");
            }
        }
    }

    @TestConfiguration
    static class Config {
        @Bean ControllableEmailSender controllableEmailSender() { return new ControllableEmailSender(); }
    }

    @Autowired KafkaTemplate<String, NotificationEvent> template;
    @Autowired DeliveryRecordRepository deliveries;
    @Autowired ControllableEmailSender email;

    private NotificationEvent event(String user) {
        return new NotificationEvent(UUID.randomUUID(), user, "ORDER_PLACED", Set.of(Channel.EMAIL), "Hi", "Body");
    }

    private DeliveryRecord awaitStatus(UUID id, DeliveryStatus status) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(deliveries.findByEventIdAndChannel(id, Channel.EMAIL))
                        .hasValueSatisfying(r -> assertThat(r.getStatus()).isEqualTo(status)));
        return deliveries.findByEventIdAndChannel(id, Channel.EMAIL).orElseThrow();
    }

    @Test
    void replayedEventIsSentOnlyOnce() {
        NotificationEvent a = event("user-1");
        NotificationEvent marker = event("user-1");   // same key -> same partition -> consumed after a's replay
        template.send("notification-events", "user-1", a);
        template.send("notification-events", "user-1", a);   // duplicate / replay
        template.send("notification-events", "user-1", marker);

        awaitStatus(marker.eventId(), DeliveryStatus.SENT);
        assertThat(email.sendCalls.get(a.eventId()).get()).isEqualTo(1);
    }

    @Test
    void transientFailureIsRetriedUntilSent() {
        NotificationEvent e = event("user-2");
        email.failuresToInject.put(e.eventId(), new AtomicInteger(2));
        template.send("notification-events", "user-2", e);

        DeliveryRecord r = awaitStatus(e.eventId(), DeliveryStatus.SENT);
        assertThat(r.getAttempts()).isEqualTo(3);
    }

    @Test
    void exhaustedRetriesEndInDeadStatus() {
        NotificationEvent e = event("user-3");
        email.failuresToInject.put(e.eventId(), new AtomicInteger(Integer.MAX_VALUE));
        template.send("notification-events", "user-3", e);

        DeliveryRecord r = awaitStatus(e.eventId(), DeliveryStatus.DEAD);
        assertThat(r.getLastError()).contains("provider down");
    }
}
