package com.saga.order.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.order.domain.*;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderSagaEventListener {

    private final OrderRepository orderRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = Topics.SHIPPING_SCHEDULED,
                   groupId = "order-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onShippingScheduled(@Payload String payload) {
        ShippingScheduledEvent event = objectMapper.readValue(payload, ShippingScheduledEvent.class);
        String key = event.getSagaId() + ":SHIPPING_SCHEDULED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] SHIPPING_SCHEDULED received — marking order CONFIRMED");

        orderRepository.findBySagaId(event.getSagaId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CONFIRMED);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
        });

        markProcessed(key);
        MDC.clear();
    }

    @KafkaListener(topics = Topics.PAYMENT_REVERSED,
                   groupId = "order-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onPaymentReversed(@Payload String payload) {
        PaymentReversedEvent event = objectMapper.readValue(payload, PaymentReversedEvent.class);
        String key = event.getSagaId() + ":PAYMENT_REVERSED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] PAYMENT_REVERSED received — marking order CANCELLED");

        orderRepository.findBySagaId(event.getSagaId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CANCELLED);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
        });

        markProcessed(key);
        MDC.clear();
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED,
                   groupId = "order-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onPaymentFailed(@Payload String payload) {
        PaymentFailedEvent event = objectMapper.readValue(payload, PaymentFailedEvent.class);
        String key = event.getSagaId() + ":PAYMENT_FAILED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] PAYMENT_FAILED received — marking order CANCELLED");

        orderRepository.findBySagaId(event.getSagaId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CANCELLED);
            order.setFailureReason(event.getReason());
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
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
