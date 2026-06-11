package com.saga.orchestrator.domain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.orchestrator.outbox.OutboxEvent;
import com.saga.orchestrator.outbox.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Saga state machine. All state transitions happen here.
 * Commands are written to the outbox in the same DB transaction as the state update —
 * this is the core of the Outbox pattern: no message is ever lost if the app crashes.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SagaManager {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public SagaInstance startSaga(UUID orderId, UUID customerId, String productId,
                                   int quantity, BigDecimal amount) {
        UUID sagaId = UUID.randomUUID();
        MDC.put("sagaId", sagaId.toString());

        SagaInstance saga = SagaInstance.builder()
                .sagaId(sagaId)
                .orderId(orderId)
                .customerId(customerId)
                .productId(productId)
                .quantity(quantity)
                .amount(amount)
                .state(SagaState.PAYMENT_PENDING)
                .build();
        sagaInstanceRepository.save(saga);

        ProcessPaymentCommand cmd = ProcessPaymentCommand.builder()
                .sagaId(sagaId)
                .orderId(orderId)
                .customerId(customerId)
                .amount(amount)
                .build();
        enqueue(OrchestratorTopics.CMD_PROCESS_PAYMENT, sagaId, cmd);

        log.info("[ORCHESTRATION] Saga STARTED — state=PAYMENT_PENDING, orderId={}", orderId);
        MDC.clear();
        return saga;
    }

    @Transactional
    public void handleReply(ServiceReply reply) {
        MDC.put("sagaId", reply.getSagaId().toString());
        SagaInstance saga = sagaInstanceRepository.findById(reply.getSagaId())
                .orElseThrow(() -> new IllegalStateException("Saga not found: " + reply.getSagaId()));

        log.info("[ORCHESTRATION] Reply received type={} currentState={}", reply.getType(), saga.getState());

        switch (reply.getType()) {
            case PAYMENT_SUCCESS -> onPaymentSuccess(saga, reply);
            case PAYMENT_FAILURE -> onPaymentFailure(saga, reply);
            case PAYMENT_REVERSED -> onPaymentReversed(saga, reply);
            case INVENTORY_SUCCESS -> onInventorySuccess(saga, reply);
            case INVENTORY_FAILURE -> onInventoryFailure(saga, reply);
            case INVENTORY_RELEASED -> onInventoryReleased(saga, reply);
            case SHIPPING_SUCCESS -> onShippingSuccess(saga, reply);
            case SHIPPING_FAILURE -> onShippingFailure(saga, reply);
        }
        MDC.clear();
    }

    // ── Happy path ─────────────────────────────────────────────────────────────

    private void onPaymentSuccess(SagaInstance saga, ServiceReply reply) {
        saga.setPaymentId(reply.getResourceId());
        saga.setState(SagaState.INVENTORY_PENDING);
        sagaInstanceRepository.save(saga);

        ReserveInventoryCommand cmd = ReserveInventoryCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .productId(saga.getProductId())
                .quantity(saga.getQuantity())
                .build();
        enqueue(OrchestratorTopics.CMD_RESERVE_INVENTORY, saga.getSagaId(), cmd);
        log.info("[ORCHESTRATION] Payment OK — state=INVENTORY_PENDING paymentId={}", reply.getResourceId());
    }

    private void onInventorySuccess(SagaInstance saga, ServiceReply reply) {
        saga.setReservationId(reply.getResourceId());
        saga.setState(SagaState.SHIPPING_PENDING);
        sagaInstanceRepository.save(saga);

        ScheduleShippingCommand cmd = ScheduleShippingCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .productId(saga.getProductId())
                .quantity(saga.getQuantity())
                .build();
        enqueue(OrchestratorTopics.CMD_SCHEDULE_SHIPPING, saga.getSagaId(), cmd);
        log.info("[ORCHESTRATION] Inventory OK — state=SHIPPING_PENDING reservationId={}", reply.getResourceId());
    }

    private void onShippingSuccess(SagaInstance saga, ServiceReply reply) {
        saga.setShipmentId(reply.getResourceId());
        saga.setTrackingNumber(reply.getTrackingNumber());
        saga.setState(SagaState.COMPLETED);
        sagaInstanceRepository.save(saga);
        log.info("[ORCHESTRATION] SAGA COMPLETED — trackingNumber={}", reply.getTrackingNumber());
    }

    // ── Compensation path ───────────────────────────────────────────────────────

    private void onPaymentFailure(SagaInstance saga, ServiceReply reply) {
        saga.setFailureReason(reply.getFailureReason());
        saga.setState(SagaState.FAILED);
        sagaInstanceRepository.save(saga);
        log.warn("[ORCHESTRATION] Payment FAILED — no compensation needed, state=FAILED reason={}",
                reply.getFailureReason());
    }

    private void onInventoryFailure(SagaInstance saga, ServiceReply reply) {
        saga.setFailureReason(reply.getFailureReason());
        saga.setState(SagaState.COMPENSATING_PAYMENT);
        sagaInstanceRepository.save(saga);

        ReversePaymentCommand cmd = ReversePaymentCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .paymentId(saga.getPaymentId())
                .build();
        enqueue(OrchestratorTopics.CMD_REVERSE_PAYMENT, saga.getSagaId(), cmd);
        log.warn("[ORCHESTRATION] Inventory FAILED — state=COMPENSATING_PAYMENT (reversing payment)");
    }

    private void onShippingFailure(SagaInstance saga, ServiceReply reply) {
        saga.setFailureReason(reply.getFailureReason());
        saga.setState(SagaState.COMPENSATING_INVENTORY);
        sagaInstanceRepository.save(saga);

        ReleaseInventoryCommand cmd = ReleaseInventoryCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .reservationId(saga.getReservationId())
                .build();
        enqueue(OrchestratorTopics.CMD_RELEASE_INVENTORY, saga.getSagaId(), cmd);
        log.warn("[ORCHESTRATION] Shipping FAILED — state=COMPENSATING_INVENTORY (releasing inventory)");
    }

    private void onInventoryReleased(SagaInstance saga, ServiceReply reply) {
        saga.setState(SagaState.COMPENSATING_PAYMENT);
        sagaInstanceRepository.save(saga);

        ReversePaymentCommand cmd = ReversePaymentCommand.builder()
                .sagaId(saga.getSagaId())
                .orderId(saga.getOrderId())
                .paymentId(saga.getPaymentId())
                .build();
        enqueue(OrchestratorTopics.CMD_REVERSE_PAYMENT, saga.getSagaId(), cmd);
        log.info("[ORCHESTRATION] Inventory released — state=COMPENSATING_PAYMENT (reversing payment)");
    }

    private void onPaymentReversed(SagaInstance saga, ServiceReply reply) {
        saga.setState(SagaState.FAILED);
        sagaInstanceRepository.save(saga);
        log.info("[ORCHESTRATION] Payment reversed — state=FAILED (saga fully compensated)");
    }

    // ── Outbox helper ───────────────────────────────────────────────────────────

    private void enqueue(String topic, UUID sagaId, Object command) {
        try {
            String payload = objectMapper.writeValueAsString(command);
            outboxEventRepository.save(OutboxEvent.builder()
                    .sagaId(sagaId)
                    .topic(topic)
                    .messageKey(sagaId.toString())
                    .payload(payload)
                    .build());
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize command for outbox", e);
        }
    }
}
