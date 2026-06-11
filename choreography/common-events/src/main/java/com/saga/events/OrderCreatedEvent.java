package com.saga.events;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {
    private UUID sagaId;
    private UUID orderId;
    private UUID customerId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
}
