package com.saga.order.api;

import com.saga.order.domain.Order;
import com.saga.order.domain.OrderRepository;
import com.saga.events.OrderCreatedEvent;
import com.saga.events.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import com.saga.order.domain.OrderStatus;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @PostMapping
    public ResponseEntity<Order> createOrder(@RequestBody CreateOrderRequest req) {
        UUID sagaId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        MDC.put("sagaId", sagaId.toString());

        Order order = Order.builder()
                .id(orderId)
                .sagaId(sagaId)
                .customerId(req.getCustomerId())
                .productId(req.getProductId())
                .quantity(req.getQuantity())
                .amount(req.getAmount())
                .status(OrderStatus.PAYMENT_PROCESSING)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();

        orderRepository.save(order);
        log.info("[CHOREOGRAPHY] Order created orderId={} — publishing ORDER_CREATED", orderId);

        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .sagaId(sagaId)
                .orderId(orderId)
                .customerId(req.getCustomerId())
                .productId(req.getProductId())
                .quantity(req.getQuantity())
                .amount(req.getAmount())
                .build();

        kafkaTemplate.send(Topics.ORDER_CREATED, sagaId.toString(), event);
        MDC.clear();
        return ResponseEntity.ok(order);
    }

    @GetMapping("/{id}/saga-status")
    public ResponseEntity<Order> getStatus(@PathVariable UUID id) {
        return orderRepository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
