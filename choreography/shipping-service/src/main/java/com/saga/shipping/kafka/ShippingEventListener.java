package com.saga.shipping.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.shipping.domain.*;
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
public class ShippingEventListener {

    private final ShipmentRepository shipmentRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = Topics.INVENTORY_RESERVED,
                   groupId = "shipping-service-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onInventoryReserved(@Payload String payload) {
        InventoryReservedEvent event = objectMapper.readValue(payload, InventoryReservedEvent.class);
        String key = event.getSagaId() + ":INVENTORY_RESERVED";
        if (isDuplicate(key)) return;

        MDC.put("sagaId", event.getSagaId().toString());
        log.info("[CHOREOGRAPHY] INVENTORY_RESERVED received — scheduling shipment");

        Shipment shipment = Shipment.builder()
                .id(UUID.randomUUID())
                .sagaId(event.getSagaId())
                .orderId(event.getOrderId())
                .trackingNumber("TRACK-" + event.getSagaId().toString().substring(0, 8).toUpperCase())
                .status(ShipmentStatus.SCHEDULED)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
        shipmentRepository.save(shipment);
        markProcessed(key);

        ShippingScheduledEvent scheduled = ShippingScheduledEvent.builder()
                .sagaId(event.getSagaId())
                .orderId(event.getOrderId())
                .shipmentId(shipment.getId())
                .trackingNumber(shipment.getTrackingNumber())
                .build();

        log.info("[CHOREOGRAPHY] Shipment scheduled shipmentId={} trackingNumber={} — publishing SHIPPING_SCHEDULED",
                shipment.getId(), shipment.getTrackingNumber());
        kafkaTemplate.send(Topics.SHIPPING_SCHEDULED, event.getSagaId().toString(), scheduled);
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
