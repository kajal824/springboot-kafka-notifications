package com.example.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.notification.domain.Channel;
import com.example.notification.domain.NotificationEvent;
import com.example.notification.kafka.NotificationDeliveryException;
import com.example.notification.kafka.NotificationProcessor;
import com.example.notification.ledger.DeliveryLedger;
import com.example.notification.sender.NotificationSender;
import com.example.notification.sender.SenderRegistry;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Fast, Docker-free tests of the processing rules. */
class NotificationProcessorTest {

    private final DeliveryLedger ledger = mock(DeliveryLedger.class);
    private final NotificationSender email = mock(NotificationSender.class);
    private final NotificationSender sms = mock(NotificationSender.class);

    private NotificationProcessor processor() {
        when(email.channel()).thenReturn(Channel.EMAIL);
        when(sms.channel()).thenReturn(Channel.SMS);
        return new NotificationProcessor(new SenderRegistry(List.of(email, sms)), ledger);
    }

    private NotificationEvent event(Set<Channel> channels) {
        return new NotificationEvent(UUID.randomUUID(), "u1", "T", channels, "t", "b");
    }

    @Test
    void alreadySentChannelIsNotSentAgain() {
        NotificationProcessor p = processor();
        NotificationEvent e = event(Set.of(Channel.EMAIL));
        when(ledger.begin(e, Channel.EMAIL)).thenReturn(Optional.empty());

        p.process(e);

        verify(email, never()).send(any(), anyString());
    }

    @Test
    void successfulSendIsMarkedSent() {
        NotificationProcessor p = processor();
        NotificationEvent e = event(Set.of(Channel.EMAIL));
        when(ledger.begin(e, Channel.EMAIL)).thenReturn(Optional.of(7L));

        p.process(e);

        verify(email).send(e, e.eventId() + ":EMAIL");
        verify(ledger).markSent(7L);
    }

    @Test
    void oneChannelFailingDoesNotBlockTheOthersButTriggersRetry() {
        NotificationProcessor p = processor();
        NotificationEvent e = event(Set.of(Channel.EMAIL, Channel.SMS));
        when(ledger.begin(e, Channel.EMAIL)).thenReturn(Optional.of(1L));
        when(ledger.begin(e, Channel.SMS)).thenReturn(Optional.of(2L));
        doThrow(new IllegalStateException("smtp down")).when(email).send(any(), anyString());

        assertThatThrownBy(() -> p.process(e)).isInstanceOf(NotificationDeliveryException.class);

        verify(ledger).markFailed(1L, "smtp down");
        verify(sms).send(e, e.eventId() + ":SMS");
        verify(ledger).markSent(2L);
    }

    @Test
    void disabledChannelIsSkipped() {
        NotificationProcessor p = processor();
        NotificationEvent e = event(Set.of(Channel.PUSH));   // no PUSH sender registered

        p.process(e);

        verify(ledger, never()).begin(any(), any());
    }

    @Test
    void invalidEventIsRejectedWithNonRetryableException() {
        NotificationProcessor p = processor();
        NotificationEvent bad = new NotificationEvent(UUID.randomUUID(), "u1", "T", Set.of(), "t", "b");

        assertThatThrownBy(() -> p.process(bad)).isInstanceOf(IllegalArgumentException.class);
        verify(ledger, never()).markSent(anyLong());
    }
}
