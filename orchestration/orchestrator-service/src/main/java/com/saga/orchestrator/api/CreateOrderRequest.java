package com.saga.orchestrator.api;

import lombok.Data;

import java.math.BigDecimal;
import java.util.UUID;

@Data
public class CreateOrderRequest {
    private UUID customerId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
}
