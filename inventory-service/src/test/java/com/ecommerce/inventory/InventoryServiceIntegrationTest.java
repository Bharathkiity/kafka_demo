package com.ecommerce.inventory;

import com.ecommerce.inventory.dto.ProductCatalogDto;
import com.ecommerce.inventory.entity.FailedEventEntity;
import com.ecommerce.inventory.entity.InventoryEntity;
import com.ecommerce.inventory.repository.FailedEventRepository;
import com.ecommerce.inventory.repository.InventoryRepository;
import com.ecommerce.inventory.repository.ProcessedEventRepository;
import com.ecommerce.inventory.service.ProductCatalogService;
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

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"inventory-commands", "inventory-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:inventory_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.cache.type=simple",
        "app.kafka.retry.initial-delay-ms=250",
        "app.kafka.retry.multiplier=1.5"
})
@DirtiesContext
class InventoryServiceIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerEndpointRegistry;

    @Autowired
    private InventoryRepository inventoryRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private FailedEventRepository failedEventRepository;

    @Autowired
    private ProductCatalogService catalogService;

    private KafkaTemplate<String, String> rawStringKafkaTemplate;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        processedEventRepository.deleteAll();
        failedEventRepository.deleteAll();

        InventoryEntity laptop = inventoryRepository.findByProductId("LAPTOP-101").orElseThrow();
        laptop.setQuantity(100);
        laptop.setPrice(new BigDecimal("1000.00"));
        inventoryRepository.save(laptop);
        catalogService.evictProductCache("LAPTOP-101");

        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        rawStringKafkaTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerProps, new StringSerializer(), new StringSerializer())
        );
    }

    @Test
    void reserveStock_reducesStockOnceEmitsStockReserved_andDuplicateIsSkipped() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-inv-verifier-1", "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "inventory-events");

            String cmdJson = """
                    {"eventId":"EVT-INV-001","orderId":"ORD-INV-001","productId":"LAPTOP-101","quantity":2,"amount":2000.00,"eventType":"RESERVE_STOCK","reason":null,"createdAt":"2026-12-14T10:00:00Z"}
                    """;
            rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-INV-001", cmdJson)).get();

            waitForInventoryEvent(consumer, "ORD-INV-001", "STOCK_RESERVED");
            assertThat(inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity()).isEqualTo(98);

            // Duplicate delivery -> idempotent skip
            rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-INV-001", cmdJson)).get();
            Thread.sleep(600);

            assertThat(inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity()).isEqualTo(98);
            assertThat(processedEventRepository.count()).isEqualTo(1);
        }
    }

    @Test
    void insufficientStock_emitsStockFailedForSagaCompensationWithoutDlt() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-inv-verifier-2", "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "inventory-events");

            String hugeOrder = """
                    {"eventId":"EVT-INV-999","orderId":"ORD-INV-999","productId":"LAPTOP-101","quantity":9999,"amount":9999000.00,"eventType":"RESERVE_STOCK","reason":null,"createdAt":"2026-12-14T10:01:00Z"}
                    """;
            rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-INV-999", hugeOrder)).get();

            waitForInventoryEvent(consumer, "ORD-INV-999", "STOCK_FAILED");
            assertThat(inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity()).isEqualTo(100);
            assertThat(failedEventRepository.findAll()).isEmpty();
        }
    }

    @Test
    void transientFailure_usesNonBlockingRetryableTopicAndLandsInDlt() throws Exception {
        String retryDemoOrder = """
                {"eventId":"EVT-RETRY-1","orderId":"ORD-RETRY-1","productId":"RETRY-DEMO","quantity":1,"amount":100.00,"eventType":"RESERVE_STOCK","reason":null,"createdAt":"2026-12-14T10:02:00Z"}
                """;
        rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-RETRY-1", retryDemoOrder)).get();

        awaitCondition(12000, () -> !failedEventRepository.findAll().isEmpty());

        List<FailedEventEntity> failed = failedEventRepository.findAll();
        assertThat(failed).hasSize(1);
        assertThat(failed.get(0).getMessageKey()).isEqualTo("ORD-RETRY-1");
        assertThat(failed.get(0).getErrorMessage()).contains("Simulated transient warehouse failure");
    }

    @Test
    void malformedJsonPoisonPill_routesDirectlyToDlt() throws Exception {
        rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "BAD-KEY-1", "{corrupted-json")).get();

        awaitCondition(8000, () -> !failedEventRepository.findAll().isEmpty());

        List<FailedEventEntity> failed = failedEventRepository.findAll();
        assertThat(failed).hasSize(1);
        assertThat(failed.get(0).getMessageKey()).isEqualTo("BAD-KEY-1");
        assertThat(failed.get(0).getRawPayload()).isEqualTo("{corrupted-json");
    }

    @Test
    void cacheAsideCatalog_cachesAndEvictsOnUpdate() {
        ProductCatalogDto first = catalogService.getProductById("LAPTOP-101");
        assertThat(first.getPrice()).isEqualByComparingTo("1000.00");

        catalogService.updateProductPrice("LAPTOP-101", new BigDecimal("1199.00"));
        ProductCatalogDto updated = catalogService.getProductById("LAPTOP-101");
        assertThat(updated.getPrice()).isEqualByComparingTo("1199.00");
    }

    @Test
    void releaseStockCompensation_restoresQuantityAndIgnoresDuplicateRelease() throws Exception {
        String reserveJson = """
                {"eventId":"EVT-RES-1","orderId":"ORD-REL-1","productId":"LAPTOP-101","quantity":3,"amount":3000.00,"eventType":"RESERVE_STOCK","reason":null,"createdAt":"2026-12-17T10:00:00Z"}
                """;
        rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-REL-1", reserveJson)).get();
        awaitCondition(8000, () -> inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity() == 97);

        String releaseJson = """
                {"eventId":"EVT-UNDO-1","orderId":"ORD-REL-1","productId":"LAPTOP-101","quantity":3,"amount":3000.00,"eventType":"RELEASE_STOCK","reason":"Cancelled","createdAt":"2026-12-17T10:00:05Z"}
                """;
        rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-REL-1", releaseJson)).get();
        awaitCondition(8000, () -> inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity() == 100);

        // Duplicate release delivery (different eventId for same order OR identical eventId) must NOT over-credit stock
        String duplicateReleaseJson = """
                {"eventId":"EVT-UNDO-2","orderId":"ORD-REL-1","productId":"LAPTOP-101","quantity":3,"amount":3000.00,"eventType":"RELEASE_STOCK","reason":"Duplicate","createdAt":"2026-12-17T10:00:06Z"}
                """;
        rawStringKafkaTemplate.send(new ProducerRecord<>("inventory-commands", "ORD-REL-1", duplicateReleaseJson)).get();
        awaitCondition(8000, () -> processedEventRepository.existsById("EVT-UNDO-1"));
        Thread.sleep(400);
        assertThat(inventoryRepository.findByProductId("LAPTOP-101").orElseThrow().getQuantity()).isEqualTo(100);
    }

    private void waitForInventoryEvent(Consumer<String, String> consumer, String orderId, String expectedStatus) {
        long deadline = System.currentTimeMillis() + 8000;
        while (System.currentTimeMillis() < deadline) {
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofMillis(300));
            for (ConsumerRecord<String, String> rec : records.records("inventory-events")) {
                if (orderId.equals(rec.key()) && rec.value().contains(expectedStatus)) {
                    return;
                }
            }
        }
        throw new AssertionError("Did not receive " + expectedStatus + " for " + orderId);
    }

    private void awaitCondition(long timeoutMs, BooleanSupplierWithException condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Condition not met within " + timeoutMs + " ms");
    }

    @FunctionalInterface
    interface BooleanSupplierWithException {
        boolean getAsBoolean() throws Exception;
    }
}
