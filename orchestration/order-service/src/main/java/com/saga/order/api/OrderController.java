package com.saga.order.api;

import com.saga.order.domain.Order;
import com.saga.order.domain.OrderRepository;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * In the orchestration variant the order-service simply stores the order record.
 * The orchestrator-service drives the saga — it creates the order via this endpoint
 * or (more typically) the order-service calls the orchestrator after saving locally.
 * For simplicity, the orchestrator-service's controller is the saga entry point.
 */
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderRepository orderRepository;

    @PostMapping
    public ResponseEntity<Order> createOrder(@RequestBody CreateOrderRequest req) {
        Order order = Order.builder()
                .id(req.getOrderId() != null ? req.getOrderId() : UUID.randomUUID())
                .sagaId(req.getSagaId())
                .customerId(req.getCustomerId())
                .productId(req.getProductId())
                .quantity(req.getQuantity())
                .amount(req.getAmount())
                .build();
        orderRepository.save(order);
        return ResponseEntity.ok(order);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Order> getOrder(@PathVariable UUID id) {
        return orderRepository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @Data
    public static class CreateOrderRequest {
        private UUID orderId;
        private UUID sagaId;
        private UUID customerId;
        private String productId;
        private int quantity;
        private BigDecimal amount;
    }
}
