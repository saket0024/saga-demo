package com.saga.payment.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.*;
import com.saga.payment.domain.*;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentCommandListener {

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = OrchestratorTopics.CMD_PROCESS_PAYMENT,
                   groupId = "orch-payment-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onProcessPayment(@Payload String payload) {
        ProcessPaymentCommand cmd = objectMapper.readValue(payload, ProcessPaymentCommand.class);
        MDC.put("sagaId", cmd.getSagaId().toString());
        log.info("[ORCHESTRATION] ProcessPayment command received amount={}", cmd.getAmount());

        Payment payment = Payment.builder()
                .id(UUID.randomUUID())
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .amount(cmd.getAmount())
                .status(PaymentStatus.COMPLETED)
                .createdAt(Instant.now())
                .build();
        paymentRepository.save(payment);

        ServiceReply reply = ServiceReply.builder()
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .type(ServiceReply.ReplyType.PAYMENT_SUCCESS)
                .resourceId(payment.getId())
                .build();

        log.info("[ORCHESTRATION] Payment captured paymentId={} — sending PAYMENT_SUCCESS reply", payment.getId());
        kafkaTemplate.send(OrchestratorTopics.REPLY_PAYMENT, cmd.getSagaId().toString(), reply);
        MDC.clear();
    }

    @KafkaListener(topics = OrchestratorTopics.CMD_REVERSE_PAYMENT,
                   groupId = "orch-payment-group",
                   containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    @SneakyThrows
    public void onReversePayment(@Payload String payload) {
        ReversePaymentCommand cmd = objectMapper.readValue(payload, ReversePaymentCommand.class);
        MDC.put("sagaId", cmd.getSagaId().toString());
        log.info("[ORCHESTRATION] ReversePayment command received paymentId={}", cmd.getPaymentId());

        paymentRepository.findBySagaId(cmd.getSagaId()).ifPresent(payment -> {
            payment.setStatus(PaymentStatus.REVERSED);
            paymentRepository.save(payment);
        });

        ServiceReply reply = ServiceReply.builder()
                .sagaId(cmd.getSagaId())
                .orderId(cmd.getOrderId())
                .type(ServiceReply.ReplyType.PAYMENT_REVERSED)
                .resourceId(cmd.getPaymentId())
                .build();

        log.info("[ORCHESTRATION] Payment reversed — sending PAYMENT_REVERSED reply");
        kafkaTemplate.send(OrchestratorTopics.REPLY_PAYMENT, cmd.getSagaId().toString(), reply);
        MDC.clear();
    }
}
