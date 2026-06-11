package com.saga.order.domain;

public enum OrderStatus {
    PENDING,
    PAYMENT_PROCESSING,
    INVENTORY_RESERVING,
    SHIPPING_SCHEDULING,
    CONFIRMED,
    CANCELLING,
    CANCELLED
}
