package com.bnk.debitcard.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * Pruebas unitarias de {@link KafkaConfig}: verifica que cada tópico se declara con el
 * nombre exacto, 1 partición y replicación 1, y que los beans de producer/consumer se
 * crean correctamente inyectando los valores requeridos por reflexión.
 *
 * @author BNK event-builder
 */
class KafkaConfigTest {

    private KafkaConfig config;

    @BeforeEach
    void setUp() {
        config = new KafkaConfig();
        // Inyectar los valores @Value que Spring normalmente resolvería desde application.yml
        ReflectionTestUtils.setField(config, "bootstrapServers", "localhost:9092");
        ReflectionTestUtils.setField(config, "consumerGroupId", "bnk-debitcard-service");
    }

    @Test
    void accountCreatedTopicHasExpectedProperties() {
        NewTopic topic = config.accountCreatedTopic();

        assertThat(topic.name()).isEqualTo("bnk.account.created");
        assertThat(topic.numPartitions()).isEqualTo(1);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }

    @Test
    void debitCardCreatedTopicHasExpectedProperties() {
        NewTopic topic = config.debitCardCreatedTopic();

        assertThat(topic.name()).isEqualTo("bnk.debitcard.created");
        assertThat(topic.numPartitions()).isEqualTo(1);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }

    @Test
    void debitCardMovementTopicHasExpectedProperties() {
        NewTopic topic = config.debitCardMovementTopic();

        assertThat(topic.name()).isEqualTo("bnk.debitcard.movement");
        assertThat(topic.numPartitions()).isEqualTo(1);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }

    @Test
    void yankiTransferTopicHasExpectedProperties() {
        NewTopic topic = config.yankiTransferTopic();

        assertThat(topic.name()).isEqualTo("bnk.yanki.transfer");
        assertThat(topic.numPartitions()).isEqualTo(1);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }

    @Test
    void producerFactoryCreatesNonNullFactory() {
        assertThat(config.producerFactory()).isNotNull();
    }

    @Test
    void kafkaTemplateCreatesNonNullTemplate() {
        assertThat(config.kafkaTemplate(config.producerFactory())).isNotNull();
    }

    @Test
    void consumerFactoryCreatesNonNullFactory() {
        assertThat(config.consumerFactory()).isNotNull();
    }

    @Test
    void kafkaListenerContainerFactoryCreatesNonNullFactory() {
        assertThat(config.kafkaListenerContainerFactory(config.consumerFactory()))
            .isNotNull();
    }

    @Test
    void producerFactoryUsesStringSerializers() {
        var configs = config.producerFactory().getConfigurationProperties();

        assertThat(configs.get("key.serializer"))
            .isEqualTo(org.apache.kafka.common.serialization.StringSerializer.class);
        assertThat(configs.get("value.serializer"))
            .isEqualTo(org.apache.kafka.common.serialization.StringSerializer.class);
    }

    @Test
    void allTopicsAreDefined() {
        List<String> expected = List.of(
            KafkaConfig.ACCOUNT_CREATED_TOPIC,
            KafkaConfig.DEBIT_CARD_CREATED_TOPIC,
            KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC,
            KafkaConfig.YANKI_TRANSFER_TOPIC
        );
        assertThat(expected).doesNotHaveDuplicates();
    }
}
