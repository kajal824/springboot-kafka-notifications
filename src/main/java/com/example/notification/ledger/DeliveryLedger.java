package com.example.notification.ledger;

import com.example.notification.domain.Channel;
import com.example.notification.domain.DeliveryStatus;
import com.example.notification.domain.NotificationEvent;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotency ledger. Each method is its own short transaction, so no DB transaction
 * is held open while we call an external provider.
 */
@Service
public class DeliveryLedger {

    private final DeliveryRecordRepository repo;

    public DeliveryLedger(DeliveryRecordRepository repo) {
        this.repo = repo;
    }

    /**
     * Claims a (event, channel) pair and records PENDING before we send.
     * Returns empty if it was already SENT (duplicate / replay) and must be skipped.
     */
    @Transactional
    public Optional<Long> begin(NotificationEvent event, Channel channel) {
        repo.insertIfAbsent(event.eventId(), event.userId(), channel.name());
        DeliveryRecord record = repo.findByEventIdAndChannel(event.eventId(), channel).orElseThrow();
        if (record.getStatus() == DeliveryStatus.SENT) {
            return Optional.empty();
        }
        record.markPending();
        return Optional.of(record.getId());
    }

    @Transactional
    public void markSent(long id) {
        repo.findById(id).orElseThrow().markSent();
    }

    @Transactional
    public void markFailed(long id, String error) {
        repo.findById(id).orElseThrow().markFailed(error);
    }

    @Transactional
    public int markDead(NotificationEvent event) {
        return repo.markDead(event.eventId());
    }
}
