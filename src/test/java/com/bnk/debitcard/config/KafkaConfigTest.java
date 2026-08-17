package com.bnk.debitcard.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

/**
 * Pruebas unitarias de {@link KafkaConfig}: verifica que cada tópico se declara con el
 * nombre exacto, 1 partición y replicación 1.
 *
 * @author BNK event-builder
 */
class KafkaConfigTest {

    private final KafkaConfig config = new KafkaConfig();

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
}
