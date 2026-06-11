package com.saga.payment.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.payment.domain.*;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventListener {

    private final PaymentRepository paymentRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = Topics.ORDER_CREATED,
                   groupId = "payment-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onOrderCreated(@Payload String payload) {
        OrderCreatedEvent event = objectMapper.readValue(payload, OrderCreatedEvent.class);
        String key = event.getSagaId() + ":ORDER_CREATED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] ORDER_CREATED received — charging amount={}", event.getAmount());

        Payment payment = Payment.builder()
                .id(UUID.randomUUID())
                .sagaId(event.getSagaId())
                .orderId(event.getOrderId())
                .amount(event.getAmount())
                .status(PaymentStatus.COMPLETED)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
        paymentRepository.save(payment);
        markProcessed(key);

        PaymentCompletedEvent completed = PaymentCompletedEvent.builder()
                .sagaId(event.getSagaId())
                .orderId(event.getOrderId())
                .paymentId(payment.getId())
                .amount(event.getAmount())
                .productId(event.getProductId())
                .quantity(event.getQuantity())
                .build();

        log.info("[CHOREOGRAPHY] Payment captured paymentId={} — publishing PAYMENT_COMPLETED", payment.getId());
        kafkaTemplate.send(Topics.PAYMENT_COMPLETED, event.getSagaId().toString(), completed);
        MDC.clear();
    }

    @KafkaListener(topics = Topics.INVENTORY_FAILED,
                   groupId = "payment-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onInventoryFailed(@Payload String payload) {
        InventoryFailedEvent event = objectMapper.readValue(payload, InventoryFailedEvent.class);
        String key = event.getSagaId() + ":INVENTORY_FAILED_compensate";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] INVENTORY_FAILED received — reversing payment (compensation)");

        paymentRepository.findBySagaId(event.getSagaId()).ifPresent(payment -> {
            payment.setStatus(PaymentStatus.REVERSED);
            payment.setUpdatedAt(Instant.now());
            paymentRepository.save(payment);

            PaymentReversedEvent reversed = PaymentReversedEvent.builder()
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .paymentId(payment.getId())
                    .build();

            log.info("[CHOREOGRAPHY] Payment reversed paymentId={} — publishing PAYMENT_REVERSED", payment.getId());
            kafkaTemplate.send(Topics.PAYMENT_REVERSED, event.getSagaId().toString(), reversed);
        });

        markProcessed(key);
        MDC.clear();
    }

    @KafkaListener(topics = Topics.SHIPPING_FAILED,
                   groupId = "payment-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onShippingFailed(@Payload String payload) {
        ShippingFailedEvent event = objectMapper.readValue(payload, ShippingFailedEvent.class);
        String key = event.getSagaId() + ":SHIPPING_FAILED_compensate";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] SHIPPING_FAILED received — reversing payment (compensation)");

        paymentRepository.findBySagaId(event.getSagaId()).ifPresent(payment -> {
            payment.setStatus(PaymentStatus.REVERSED);
            payment.setUpdatedAt(Instant.now());
            paymentRepository.save(payment);

            PaymentReversedEvent reversed = PaymentReversedEvent.builder()
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .paymentId(payment.getId())
                    .build();

            log.info("[CHOREOGRAPHY] Payment reversed (shipping failure) — publishing PAYMENT_REVERSED");
            kafkaTemplate.send(Topics.PAYMENT_REVERSED, event.getSagaId().toString(), reversed);
        });

        markProcessed(key);
        MDC.clear();
    }

    private boolean isDuplicate(String key) {
        if (processedEventRepository.existsById(key)) {
            log.warn("Duplicate event ignored key={}", key);
            return true;
        }
        return false;
    }

    private void markProcessed(String key) {
        processedEventRepository.save(ProcessedEvent.builder()
                .eventId(key)
                .processedAt(Instant.now())
                .build());
    }
}
