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
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryCommandListener {

    private final ReservationRepository reservationRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${inventory.out-of-stock-product:}")
    private String outOfStockProduct;

    @KafkaListener(topics = OrchestratorTopics.CMD_RESERVE_INVENTORY,
                   groupId = "orch-inventory-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onReserveInventory(String payload) {
        ReserveInventoryCommand cmd = objectMapper.readValue(payload, ReserveInventoryCommand.class);
        MDC.put("sagaId", cmd.getSagaId().toString());
        log.info("[ORCHESTRATION] ReserveInventory command received product={} qty={}", cmd.getProductId(), cmd.getQuantity());

        boolean outOfStock = outOfStockProduct != null
                && !outOfStockProduct.isBlank()
                && outOfStockProduct.equalsIgnoreCase(cmd.getProductId());

        ServiceReply reply;
        if (outOfStock) {
            reply = ServiceReply.builder()
                    .sagaId(cmd.getSagaId())
                    .orderId(cmd.getOrderId())
                    .type(ServiceReply.ReplyType.INVENTORY_FAILURE)
                    .failureReason("Out of stock: " + cmd.getProductId())
                    .build();
            log.warn("[ORCHESTRATION] Inventory FAILED (out-of-stock) product={} — sending INVENTORY_FAILURE", cmd.getProductId());
        } else {
            Reservation reservation = Reservation.builder()
                    .id(UUID.randomUUID())
                    .sagaId(cmd.getSagaId())
                    .orderId(cmd.getOrderId())
                    .productId(cmd.getProductId())
                    .quantity(cmd.getQuantity())
                    .status(ReservationStatus.RESERVED)
                    .createdAt(Instant.now())
                    .build();
            reservationRepository.save(reservation);

            reply = ServiceReply.builder()
                    .sagaId(cmd.getSagaId())
                    .orderId(cmd.getOrderId())
                    .type(ServiceReply.ReplyType.INVENTORY_SUCCESS)
                    .resourceId(reservation.getId())
                    .build();
            log.info("[ORCHESTRATION] Inventory reserved reservationId={} — sending INVENTORY_SUCCESS", reservation.getId());
        }

        kafkaTemplate.send(OrchestratorTopics.REPLY_INVENTORY, cmd.getSagaId().toString(), reply);
        MDC.clear();
    }

    @KafkaListener(topics = OrchestratorTopics.CMD_RELEASE_INVENTORY,
                   groupId = "orch-inventory-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onReleaseInventory(String payload) {
        ReleaseInventoryCommand cmd = objectMapper.readValue(payload, ReleaseInventoryCommand.class);
        MDC.put("sagaId", cmd.getSagaId().toString());
        log.info("[ORCHESTRATION] ReleaseInventory command received reservationId={}", cmd.getReservationId());

        reservationRepository.findBySagaId(cmd.getSagaId()).ifPresent(r -> {
            r.setStatus(ReservationStatus.RELEASED);
            reservationRepository.save(r);
        });

        ServiceReply reply = ServiceReply.builder()
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .type(ServiceReply.ReplyType.INVENTORY_RELEASED)
                .resourceId(cmd.getReservationId())
                .build();

        log.info("[ORCHESTRATION] Inventory released — sending INVENTORY_RELEASED reply");
        kafkaTemplate.send(OrchestratorTopics.REPLY_INVENTORY, cmd.getSagaId().toString(), reply);
        MDC.clear();
    }
}
