package com.saga.inventory.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.inventory.domain.*;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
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
public class InventoryEventListener {

    private final ReservationRepository reservationRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    /**
     * Set to a product ID to simulate out-of-stock.
     * Pass via env var: INVENTORY_OUT_OF_STOCK_PRODUCT=PROD-FAIL
     */
    @Value("${inventory.out-of-stock-product:}")
    private String outOfStockProduct;

    @KafkaListener(topics = Topics.PAYMENT_COMPLETED,
                   groupId = "inventory-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onPaymentCompleted(@Payload String payload) {
        PaymentCompletedEvent event = objectMapper.readValue(payload, PaymentCompletedEvent.class);
        String key = event.getSagaId() + ":PAYMENT_COMPLETED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] PAYMENT_COMPLETED received — checking inventory for product={}",
                event.getProductId());

        markProcessed(key);

        boolean outOfStock = outOfStockProduct != null
                && !outOfStockProduct.isBlank()
                && outOfStockProduct.equalsIgnoreCase(event.getProductId());

        if (outOfStock) {
            InventoryFailedEvent failed = InventoryFailedEvent.builder()
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .productId(event.getProductId())
                    .reason("Out of stock for product: " + event.getProductId())
                    .build();
            log.warn("[CHOREOGRAPHY] Inventory FAILED product={} — publishing INVENTORY_FAILED",
                    event.getProductId());
            kafkaTemplate.send(Topics.INVENTORY_FAILED, event.getSagaId().toString(), failed);
        } else {
            Reservation reservation = Reservation.builder()
                    .id(UUID.randomUUID())
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .productId(event.getProductId())
                    .quantity(event.getQuantity())
                    .status(ReservationStatus.RESERVED)
                    .createdAt(Instant.now())
                    .updatedAt(Instant.now())
                    .build();
            reservationRepository.save(reservation);

            InventoryReservedEvent reserved = InventoryReservedEvent.builder()
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .productId(event.getProductId())
                    .quantity(event.getQuantity())
                    .build();
            log.info("[CHOREOGRAPHY] Inventory reserved reservationId={} — publishing INVENTORY_RESERVED",
                    reservation.getId());
            kafkaTemplate.send(Topics.INVENTORY_RESERVED, event.getSagaId().toString(), reserved);
        }
        MDC.clear();
    }

    @KafkaListener(topics = Topics.SHIPPING_FAILED,
                   groupId = "inventory-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onShippingFailed(@Payload String payload) {
        ShippingFailedEvent event = objectMapper.readValue(payload, ShippingFailedEvent.class);
        String key = event.getSagaId() + ":SHIPPING_FAILED_inv_compensate";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] SHIPPING_FAILED received — releasing inventory (compensation)");

        reservationRepository.findBySagaId(event.getSagaId()).ifPresent(reservation -> {
            reservation.setStatus(ReservationStatus.RELEASED);
            reservation.setUpdatedAt(Instant.now());
            reservationRepository.save(reservation);

            InventoryReleasedEvent released = InventoryReleasedEvent.builder()
                    .sagaId(event.getSagaId())
                    .orderId(event.getOrderId())
                    .productId(reservation.getProductId())
                    .quantity(reservation.getQuantity())
                    .build();

            log.info("[CHOREOGRAPHY] Inventory released — publishing INVENTORY_RELEASED");
            kafkaTemplate.send(Topics.INVENTORY_RELEASED, event.getSagaId().toString(), released);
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
