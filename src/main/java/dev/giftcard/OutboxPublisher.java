package dev.giftcard;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "giftcard.outbox.enabled", havingValue = "true")
class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int MAX_EVENTS_PER_POLL = 20;

    private final RedemptionOutbox outbox;

    OutboxPublisher(RedemptionOutbox outbox) {
        this.outbox = outbox;
    }

    @Scheduled(fixedDelayString = "${giftcard.outbox.poll-delay}")
    public void publishPending() {
        try {
            for (int sent = 0; sent < MAX_EVENTS_PER_POLL; sent++) {
                if (!outbox.publishNext()) {
                    return;
                }
            }
        } catch (RuntimeException failure) {
            log.warn("Outbox publishing failed. The worker will retry on the next poll: {}", failure.toString());
        }
    }
}
