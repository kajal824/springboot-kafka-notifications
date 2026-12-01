package com.example.notification.ledger;

import com.example.notification.domain.Channel;
import com.example.notification.domain.DeliveryStatus;
import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "notification_delivery")
public class DeliveryRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "user_id", nullable = false)
    private String userId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Channel channel;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private DeliveryStatus status;

    @Column(nullable = false)
    private int attempts;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "created_at", nullable = false, updatable = false, insertable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt = Instant.now();

    protected DeliveryRecord() { }

    public Long getId() { return id; }
    public UUID getEventId() { return eventId; }
    public String getUserId() { return userId; }
    public Channel getChannel() { return channel; }
    public DeliveryStatus getStatus() { return status; }
    public int getAttempts() { return attempts; }
    public String getLastError() { return lastError; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }

    void markPending() {
        this.status = DeliveryStatus.PENDING;
        this.attempts++;
        this.updatedAt = Instant.now();
    }

    void markSent() {
        this.status = DeliveryStatus.SENT;
        this.lastError = null;
        this.updatedAt = Instant.now();
    }

    void markFailed(String error) {
        this.status = DeliveryStatus.FAILED;
        this.lastError = error;
        this.updatedAt = Instant.now();
    }
}
