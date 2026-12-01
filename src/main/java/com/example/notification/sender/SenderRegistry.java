package com.example.notification.sender;

import com.example.notification.domain.Channel;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Component;

/** Collects whichever senders the active configuration enabled. */
@Component
public class SenderRegistry {

    private final Map<Channel, NotificationSender> senders = new EnumMap<>(Channel.class);

    public SenderRegistry(List<NotificationSender> available) {
        for (NotificationSender s : available) {
            if (senders.put(s.channel(), s) != null) {
                throw new IllegalStateException("Multiple senders configured for " + s.channel());
            }
        }
    }

    public Optional<NotificationSender> forChannel(Channel channel) {
        return Optional.ofNullable(senders.get(channel));
    }
}
