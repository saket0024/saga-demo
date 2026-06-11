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
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class ShippingCommandListener {

    private final ShipmentRepository shipmentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = OrchestratorTopics.CMD_SCHEDULE_SHIPPING,
                   groupId = "orch-shipping-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onScheduleShipping(String payload) {
        ScheduleShippingCommand cmd = objectMapper.readValue(payload, ScheduleShippingCommand.class);
        MDC.put("sagaId", cmd.getSagaId().toString());
        log.info("[ORCHESTRATION] ScheduleShipping command received product={} qty={}", cmd.getProductId(), cmd.getQuantity());

        Shipment shipment = Shipment.builder()
                .id(UUID.randomUUID())
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .trackingNumber("TRACK-" + cmd.getSagaId().toString().substring(0, 8).toUpperCase())
                .status(ShipmentStatus.SCHEDULED)
                .createdAt(Instant.now())
                .build();
        shipmentRepository.save(shipment);

        ServiceReply reply = ServiceReply.builder()
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .type(ServiceReply.ReplyType.SHIPPING_SUCCESS)
                .resourceId(shipment.getId())
                .trackingNumber(shipment.getTrackingNumber())
                .build();

        log.info("[ORCHESTRATION] Shipment scheduled shipmentId={} tracking={} — sending SHIPPING_SUCCESS",
                shipment.getId(), shipment.getTrackingNumber());
        kafkaTemplate.send(OrchestratorTopics.REPLY_SHIPPING, cmd.getSagaId().toString(), reply);
        MDC.clear();
    }
}
