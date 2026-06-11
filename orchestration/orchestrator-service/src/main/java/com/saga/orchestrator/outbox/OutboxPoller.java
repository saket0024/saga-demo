package com.saga.orchestrator.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Polls the outbox table and publishes unpublished events to Kafka.
 * Runs on a fixed interval; marks each event published after successful send.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPoller {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> stringKafkaTemplate;

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:500}")
    @Transactional
    public void poll() {
        List<OutboxEvent> pending = outboxEventRepository.findByPublishedFalseOrderByCreatedAtAsc();
        if (pending.isEmpty()) return;

        for (OutboxEvent event : pending) {
            MDC.put("sagaId", event.getSagaId().toString());
            try {
                stringKafkaTemplate.send(event.getTopic(), event.getMessageKey(), event.getPayload())
                        .whenComplete((result, ex) -> {
                            if (ex == null) {
                                log.debug("[OUTBOX] Published topic={} sagaId={}", event.getTopic(), event.getSagaId());
                            } else {
                                log.error("[OUTBOX] Failed to publish topic={} sagaId={}", event.getTopic(), event.getSagaId(), ex);
                            }
                        });
                event.setPublished(true);
                event.setPublishedAt(Instant.now());
                outboxEventRepository.save(event);
            } catch (Exception e) {
                log.error("[OUTBOX] Error publishing outbox event id={}", event.getId(), e);
            } finally {
                MDC.clear();
            }
        }
    }
}
