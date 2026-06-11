package com.saga.orchestrator.kafka;

import com.saga.events.OrchestratorTopics;
import com.saga.events.ServiceReply;
import com.saga.orchestrator.domain.SagaManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Single fan-in listener: all service replies arrive on dedicated reply topics.
 * The orchestrator processes them sequentially via SagaManager.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class ReplyListener {

    private final SagaManager sagaManager;

    @KafkaListener(
        topics = {
            OrchestratorTopics.REPLY_PAYMENT,
            OrchestratorTopics.REPLY_INVENTORY,
            OrchestratorTopics.REPLY_SHIPPING
        },
        groupId = "orchestrator-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void onReply(ServiceReply reply) {
        MDC.put("sagaId", reply.getSagaId().toString());
        log.info("[ORCHESTRATION] Reply arrived type={}", reply.getType());
        sagaManager.handleReply(reply);
        MDC.clear();
    }
}
