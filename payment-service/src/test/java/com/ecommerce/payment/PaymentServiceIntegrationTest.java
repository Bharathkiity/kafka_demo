package com.ecommerce.payment;

import com.ecommerce.payment.entity.PaymentEntity;
import com.ecommerce.payment.repository.PaymentRepository;
import com.ecommerce.payment.service.PaymentGatewayClient;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"order-events", "payment-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:payment_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
@DirtiesContext
class PaymentServiceIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerEndpointRegistry;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private PaymentGatewayClient gatewayClient;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    private KafkaTemplate<String, String> testProducer;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        paymentRepository.deleteAll();
        gatewayClient.setGatewayHealthy(true);
        circuitBreakerRegistry.circuitBreaker("paymentGateway").reset();

        Map<String, Object> props = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        testProducer = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new StringSerializer()));
    }

    @Test
    void orderCreatedChargesPaymentAndOrderCancelledRefundsCompensation() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-payment-verifier", "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "payment-events");

            String orderCreated = """
                    {"eventId":"EVT-P1","orderId":"ORD-PAY-1","productId":"LAPTOP-101","quantity":2,"amount":2000.00,"eventType":"ORDER_CREATED","reason":null,"createdAt":"2026-12-14T10:00:00Z"}
                    """;
            testProducer.send(new ProducerRecord<>("order-events", "ORD-PAY-1", orderCreated)).get();

            waitForPaymentEvent(consumer, "ORD-PAY-1", "PAYMENT_COMPLETED");
            PaymentEntity completed = paymentRepository.findByOrderId("ORD-PAY-1").orElseThrow();
            assertThat(completed.getStatus()).isEqualTo("COMPLETED");

            // Now simulate Saga Compensation (ORDER_CANCELLED due to inventory failure)
            String orderCancelled = """
                    {"eventId":"EVT-P2","orderId":"ORD-PAY-1","productId":"LAPTOP-101","quantity":2,"amount":2000.00,"eventType":"ORDER_CANCELLED","reason":"Insufficient stock","createdAt":"2026-12-14T10:00:02Z"}
                    """;
            testProducer.send(new ProducerRecord<>("order-events", "ORD-PAY-1", orderCancelled)).get();

            waitForPaymentEvent(consumer, "ORD-PAY-1", "PAYMENT_REFUNDED");
            PaymentEntity refunded = paymentRepository.findByOrderId("ORD-PAY-1").orElseThrow();
            assertThat(refunded.getStatus()).isEqualTo("REFUNDED");
            assertThat(refunded.getRefundedAt()).isNotNull();
        }
    }

    @Test
    void unhealthyGatewayTripsResilience4jCircuitBreakerAndEmitsPaymentFailed() throws Exception {
        gatewayClient.setGatewayHealthy(false);

        for (int i = 1; i <= 3; i++) {
            String orderId = "ORD-CB-" + i;
            String orderCreated = """
                    {"eventId":"EVT-CB-%d","orderId":"%s","productId":"LAPTOP-101","quantity":1,"amount":1000.00,"eventType":"ORDER_CREATED","reason":null,"createdAt":"2026-12-14T10:01:00Z"}
                    """.formatted(i, orderId);
            testProducer.send(new ProducerRecord<>("order-events", orderId, orderCreated)).get();
        }

        long deadline = System.currentTimeMillis() + 8000;
        while (System.currentTimeMillis() < deadline) {
            if (paymentRepository.count() == 3
                    && circuitBreakerRegistry.circuitBreaker("paymentGateway").getState() == CircuitBreaker.State.OPEN) {
                break;
            }
            Thread.sleep(100);
        }

        assertThat(circuitBreakerRegistry.circuitBreaker("paymentGateway").getState())
                .isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(paymentRepository.findByOrderId("ORD-CB-3").orElseThrow().getStatus())
                .isEqualTo("FAILED");
    }

    private void waitForPaymentEvent(Consumer<String, String> consumer, String orderId, String status) {
        long deadline = System.currentTimeMillis() + 8000;
        while (System.currentTimeMillis() < deadline) {
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofMillis(300));
            for (ConsumerRecord<String, String> rec : records.records("payment-events")) {
                if (orderId.equals(rec.key()) && rec.value().contains(status)) {
                    return;
                }
            }
        }
        throw new AssertionError("Did not receive " + status + " for " + orderId);
    }
}
