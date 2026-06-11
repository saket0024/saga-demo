package com.saga.events;

public final class Topics {
    private Topics() {}

    // Forward flow
    public static final String ORDER_CREATED       = "choreography.order.created";
    public static final String PAYMENT_COMPLETED   = "choreography.payment.completed";
    public static final String PAYMENT_FAILED      = "choreography.payment.failed";
    public static final String INVENTORY_RESERVED  = "choreography.inventory.reserved";
    public static final String INVENTORY_FAILED    = "choreography.inventory.failed";
    public static final String SHIPPING_SCHEDULED  = "choreography.shipping.scheduled";
    public static final String SHIPPING_FAILED     = "choreography.shipping.failed";

    // Compensation flow
    public static final String PAYMENT_REVERSED    = "choreography.payment.reversed";
    public static final String INVENTORY_RELEASED  = "choreography.inventory.released";
}
