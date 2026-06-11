package com.saga.events;

public final class OrchestratorTopics {
    private OrchestratorTopics() {}

    // Commands (orchestrator → services)
    public static final String CMD_PROCESS_PAYMENT    = "orch.cmd.payment.process";
    public static final String CMD_REVERSE_PAYMENT    = "orch.cmd.payment.reverse";
    public static final String CMD_RESERVE_INVENTORY  = "orch.cmd.inventory.reserve";
    public static final String CMD_RELEASE_INVENTORY  = "orch.cmd.inventory.release";
    public static final String CMD_SCHEDULE_SHIPPING  = "orch.cmd.shipping.schedule";

    // Replies (services → orchestrator)
    public static final String REPLY_PAYMENT          = "orch.reply.payment";
    public static final String REPLY_INVENTORY        = "orch.reply.inventory";
    public static final String REPLY_SHIPPING         = "orch.reply.shipping";
}
