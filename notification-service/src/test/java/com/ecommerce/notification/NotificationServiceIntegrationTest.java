package com.ecommerce.notification;

import com.ecommerce.notification.entity.NotificationLogEntity;
import com.ecommerce.notification.repository.NotificationLogRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"order-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:notification_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
@DirtiesContext
class NotificationServiceIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerEndpointRegistry;

    @Autowired
    private NotificationLogRepository repository;

    private KafkaTemplate<String, String> rawKafkaTemplate;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        repository.deleteAll();

        Map<String, Object> props = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        rawKafkaTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new StringSerializer())
        );
    }

    @Test
    void consumesOrderSagaEventsIdempotentlyAndPersistsNotificationLog() throws Exception {
        String confirmedJson = """
                {
                  "eventId": "EVT-NOTIF-101",
                  "orderId": "ORD-NOTIF-101",
                  "productId": "LAPTOP-101",
                  "quantity": 2,
                  "amount": 2000.00,
                  "eventType": "ORDER_CONFIRMED",
                  "reason": null,
                  "createdAt": "2026-12-14T10:00:00Z"
                }
                """;

        rawKafkaTemplate.send(new ProducerRecord<>("order-events", "ORD-NOTIF-101", confirmedJson)).get();

        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline && !repository.existsByEventId("EVT-NOTIF-101")) {
            Thread.sleep(100);
        }

        // Duplicate delivery must be ignored idempotently
        rawKafkaTemplate.send(new ProducerRecord<>("order-events", "ORD-NOTIF-101", confirmedJson)).get();
        Thread.sleep(600);

        List<NotificationLogEntity> logs = repository.findAll();
        assertThat(logs).hasSize(1);
        assertThat(logs.get(0).getOrderId()).isEqualTo("ORD-NOTIF-101");
        assertThat(logs.get(0).getMessage()).contains("CONFIRMED");
    }
}
