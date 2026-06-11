package com.saga.orchestrator.domain;

public enum SagaState {
    STARTED,
    PAYMENT_PENDING,
    INVENTORY_PENDING,
    SHIPPING_PENDING,
    COMPLETED,

    // Compensation states
    COMPENSATING_INVENTORY,  // Releasing inventory reservation
    COMPENSATING_PAYMENT,    // Reversing payment
    FAILED
}
