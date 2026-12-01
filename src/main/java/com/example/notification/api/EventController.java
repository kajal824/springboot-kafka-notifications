package com.example.notification.api;

import com.example.notification.domain.Channel;
import com.example.notification.domain.NotificationEvent;
import com.example.notification.ledger.DeliveryRecord;
import com.example.notification.ledger.DeliveryRecordRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

/** Demo entry point so you can drive the pipeline with curl. Real producers would publish directly. */
@RestController
@RequestMapping("/api")
public class EventController {

    public record PublishRequest(UUID eventId, @NotBlank String userId, @NotBlank String type,
                                 @NotEmpty Set<Channel> channels, String title, String body) { }

    private final KafkaTemplate<String, NotificationEvent> kafka;
    private final DeliveryRecordRepository deliveries;
    private final String topic;

    public EventController(KafkaTemplate<String, NotificationEvent> kafka,
                           DeliveryRecordRepository deliveries,
                           @Value("${notification.topic}") String topic) {
        this.kafka = kafka;
        this.deliveries = deliveries;
        this.topic = topic;
    }

    @PostMapping("/events")
    public ResponseEntity<Map<String, UUID>> publish(@Valid @RequestBody PublishRequest r) {
        UUID id = r.eventId() != null ? r.eventId() : UUID.randomUUID();
        // key = userId -> same partition -> per-user ordering
        kafka.send(topic, r.userId(),
                new NotificationEvent(id, r.userId(), r.type(), r.channels(), r.title(), r.body()));
        return ResponseEntity.accepted().body(Map.of("eventId", id));
    }

    @GetMapping("/events/{eventId}/deliveries")
    public List<DeliveryRecord> deliveries(@PathVariable UUID eventId) {
        return deliveries.findByEventId(eventId);
    }
}
