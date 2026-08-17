package com.bnk.debitcard.config;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * Configuración explícita de Kafka para el microservicio de tarjetas de débito.
 *
 * <p>Declara los {@code ProducerFactory}, {@code KafkaTemplate}, {@code ConsumerFactory}
 * y {@code ConcurrentKafkaListenerContainerFactory} de forma manual para garantizar que
 * existan en el contexto. En Spring Boot 4.1 + spring-kafka 4.1 la clase
 * {@code KafkaAutoConfiguration} / {@code KafkaProperties} fue eliminada del módulo
 * spring-boot-autoconfigure, por lo que la auto-configuración se basa en
 * {@code @EnableKafka} + {@code KafkaBootstrapConfiguration}. Definir estos beans
 * explícitamente evita cualquier ambigüedad.</p>
 *
 * <p>También declara los tópicos Kafka del servicio:</p>
 * <ul>
 *   <li>CONSUME {@code bnk.account.created} para mantener el read-model local de
 *       cuentas vinculables ({@code linkedAccounts}).</li>
 *   <li>CONSUME {@code bnk.yanki.transfer} para liquidar movimientos DEBIT/CREDIT en las
 *       cuentas vinculadas a las tarjetas de débito asociadas a las billeteras Yanki.</li>
 *   <li>PRODUCE {@code bnk.debitcard.created} cuando se emite una tarjeta.</li>
 *   <li>PRODUCE {@code bnk.debitcard.movement} cuando se registra un movimiento.</li>
 * </ul>
 *
 * @author BNK event-builder
 */
@EnableKafka
@Configuration
public class KafkaConfig {

    /** Tópico consumido: evento de cuenta bancaria creada (account-service). */
    public static final String ACCOUNT_CREATED_TOPIC = "bnk.account.created";

    /** Tópico producido: evento de tarjeta de débito creada. */
    public static final String DEBIT_CARD_CREATED_TOPIC = "bnk.debitcard.created";

    /** Tópico producido: evento de movimiento de tarjeta de débito. */
    public static final String DEBIT_CARD_MOVEMENT_TOPIC = "bnk.debitcard.movement";

    /** Tópico consumido: evento de transferencia Yanki (yanki-service). */
    public static final String YANKI_TRANSFER_TOPIC = "bnk.yanki.transfer";

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroupId;

    // ------------------------------------------------------------------ Producer

    /**
     * Crea la {@link ProducerFactory} con serializadores String.
     *
     * <p>Utiliza {@code bootstrap-servers} y los serializadores configurados en
     * {@code application.yml}.</p>
     *
     * @return factory de productores Kafka
     */
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * {@link KafkaTemplate} utilizado por los publicadores de eventos del servicio.
     *
     * @param producerFactory factory de productores
     * @return template Kafka con clave/valor String
     */
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(
            ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    // ------------------------------------------------------------------ Consumer

    /**
     * Crea la {@link ConsumerFactory} con deserializadores String.
     *
     * <p>Utiliza el {@code group-id} configurado en {@code application.yml}.</p>
     *
     * @return factory de consumidores Kafka
     */
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * Factory de contenedores listener para los {@code @KafkaListener} del servicio.
     *
     * <p>Configura el modo de acknowledgment a {@code RECORD} (menor latencia) y
     * concurrencia de 1 hilo (suficiente para desarrollo).</p>
     *
     * @param consumerFactory factory de consumidores
     * @return factory de contenedores para listeners
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String>
            kafkaListenerContainerFactory(ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setConcurrency(1);
        return factory;
    }

    // ----------------------------------------------------------------- Tópicos

    /**
     * Tópico {@code bnk.account.created}.
     *
     * @return definición del tópico
     */
    @Bean
    public NewTopic accountCreatedTopic() {
        return new NewTopic(ACCOUNT_CREATED_TOPIC, 1, (short) 1);
    }

    /**
     * Tópico {@code bnk.debitcard.created}.
     *
     * @return definición del tópico
     */
    @Bean
    public NewTopic debitCardCreatedTopic() {
        return new NewTopic(DEBIT_CARD_CREATED_TOPIC, 1, (short) 1);
    }

    /**
     * Tópico {@code bnk.debitcard.movement}.
     *
     * @return definición del tópico
     */
    @Bean
    public NewTopic debitCardMovementTopic() {
        return new NewTopic(DEBIT_CARD_MOVEMENT_TOPIC, 1, (short) 1);
    }

    /**
     * Tópico {@code bnk.yanki.transfer}.
     *
     * @return definición del tópico
     */
    @Bean
    public NewTopic yankiTransferTopic() {
        return new NewTopic(YANKI_TRANSFER_TOPIC, 1, (short) 1);
    }
}
