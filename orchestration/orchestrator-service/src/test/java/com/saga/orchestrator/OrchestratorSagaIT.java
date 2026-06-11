package com.saga.orchestrator;

import com.saga.events.ServiceReply;
import com.saga.orchestrator.domain.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for the orchestrator saga state machine.
 * Uses embedded Kafka; drives the state machine by directly calling SagaManager
 * (bypassing the Kafka listener) to test all state transitions in isolation.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedKafka(
    partitions = 1,
    topics = {
        "orch.cmd.payment.process",
        "orch.cmd.payment.reverse",
        "orch.cmd.inventory.reserve",
        "orch.cmd.inventory.release",
        "orch.cmd.shipping.schedule",
        "orch.reply.payment",
        "orch.reply.inventory",
        "orch.reply.shipping"
    }
)
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.consumer.auto-offset-reset=earliest",
    "outbox.poll-interval-ms=100"
})
class OrchestratorSagaIT {

    @Autowired
    private SagaManager sagaManager;

    @Autowired
    private SagaInstanceRepository sagaInstanceRepository;

    @Test
    void happyPath_completesAllSteps() {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();

        // Start saga
        SagaInstance saga = sagaManager.startSaga(orderId, customerId, "PROD-001", 2, BigDecimal.valueOf(99.99));
        assertThat(saga.getState()).isEqualTo(SagaState.PAYMENT_PENDING);
        assertThat(saga.getSagaId()).isNotNull();

        // Simulate PAYMENT_SUCCESS reply
        UUID paymentId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.PAYMENT_SUCCESS)
                .resourceId(paymentId)
                .build());

        SagaInstance afterPayment = sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow();
        assertThat(afterPayment.getState()).isEqualTo(SagaState.INVENTORY_PENDING);
        assertThat(afterPayment.getPaymentId()).isEqualTo(paymentId);

        // Simulate INVENTORY_SUCCESS reply
        UUID reservationId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.INVENTORY_SUCCESS)
                .resourceId(reservationId)
                .build());

        SagaInstance afterInventory = sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow();
        assertThat(afterInventory.getState()).isEqualTo(SagaState.SHIPPING_PENDING);
        assertThat(afterInventory.getReservationId()).isEqualTo(reservationId);

        // Simulate SHIPPING_SUCCESS reply
        UUID shipmentId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.SHIPPING_SUCCESS)
                .resourceId(shipmentId)
                .trackingNumber("TRACK-HAPPY-001")
                .build());

        SagaInstance completed = sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow();
        assertThat(completed.getState()).isEqualTo(SagaState.COMPLETED);
        assertThat(completed.getTrackingNumber()).isEqualTo("TRACK-HAPPY-001");
    }

    @Test
    void inventoryFailure_triggersFullCompensation() {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();

        SagaInstance saga = sagaManager.startSaga(orderId, customerId, "PROD-OUT-OF-STOCK", 5, BigDecimal.valueOf(199.99));
        assertThat(saga.getState()).isEqualTo(SagaState.PAYMENT_PENDING);

        // Payment succeeds
        UUID paymentId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.PAYMENT_SUCCESS)
                .resourceId(paymentId)
                .build());

        assertThat(sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow().getState())
                .isEqualTo(SagaState.INVENTORY_PENDING);

        // Inventory fails — compensation should kick in
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.INVENTORY_FAILURE)
                .failureReason("Out of stock: PROD-OUT-OF-STOCK")
                .build());

        SagaInstance compensating = sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow();
        assertThat(compensating.getState()).isEqualTo(SagaState.COMPENSATING_PAYMENT);
        assertThat(compensating.getFailureReason()).contains("Out of stock");

        // Payment reversal completes
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId())
                .orderId(orderId)
                .type(ServiceReply.ReplyType.PAYMENT_REVERSED)
                .resourceId(paymentId)
                .build());

        SagaInstance failed = sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow();
        assertThat(failed.getState()).isEqualTo(SagaState.FAILED);
    }

    @Test
    void shippingFailure_triggersInventoryAndPaymentCompensation() {
        UUID orderId = UUID.randomUUID();
        SagaInstance saga = sagaManager.startSaga(orderId, UUID.randomUUID(), "PROD-001", 1, BigDecimal.valueOf(50));

        UUID paymentId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId()).orderId(orderId)
                .type(ServiceReply.ReplyType.PAYMENT_SUCCESS).resourceId(paymentId).build());

        UUID reservationId = UUID.randomUUID();
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId()).orderId(orderId)
                .type(ServiceReply.ReplyType.INVENTORY_SUCCESS).resourceId(reservationId).build());

        // Shipping fails
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId()).orderId(orderId)
                .type(ServiceReply.ReplyType.SHIPPING_FAILURE)
                .failureReason("No carrier available").build());

        assertThat(sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow().getState())
                .isEqualTo(SagaState.COMPENSATING_INVENTORY);

        // Inventory released
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId()).orderId(orderId)
                .type(ServiceReply.ReplyType.INVENTORY_RELEASED).resourceId(reservationId).build());

        assertThat(sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow().getState())
                .isEqualTo(SagaState.COMPENSATING_PAYMENT);

        // Payment reversed
        sagaManager.handleReply(ServiceReply.builder()
                .sagaId(saga.getSagaId()).orderId(orderId)
                .type(ServiceReply.ReplyType.PAYMENT_REVERSED).resourceId(paymentId).build());

        assertThat(sagaInstanceRepository.findById(saga.getSagaId()).orElseThrow().getState())
                .isEqualTo(SagaState.FAILED);
    }
}
