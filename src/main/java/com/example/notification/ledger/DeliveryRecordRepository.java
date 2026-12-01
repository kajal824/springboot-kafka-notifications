package com.example.notification.ledger;

import com.example.notification.domain.Channel;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface DeliveryRecordRepository extends JpaRepository<DeliveryRecord, Long> {

    Optional<DeliveryRecord> findByEventIdAndChannel(UUID eventId, Channel channel);

    List<DeliveryRecord> findByEventId(UUID eventId);

    /** Race-free insert: the unique (event_id, channel) constraint is the idempotency guard. */
    @Modifying
    @Query(value = """
            insert into notification_delivery (event_id, user_id, channel, status, attempts)
            values (:eventId, :userId, :channel, 'PENDING', 0)
            on conflict (event_id, channel) do nothing
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") UUID eventId,
                       @Param("userId") String userId,
                       @Param("channel") String channel);

    @Modifying
    @Query(value = """
            update notification_delivery set status = 'DEAD', updated_at = now()
            where event_id = :eventId and status <> 'SENT'
            """, nativeQuery = true)
    int markDead(@Param("eventId") UUID eventId);
}
