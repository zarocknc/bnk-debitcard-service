package com.bnk.debitcard.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declaración de los tópicos Kafka del microservicio de tarjetas de débito.
 *
 * <p>Cada tópico se declara con 1 partición y factor de replicación 1 (entorno de
 * desarrollo). El servicio:</p>
 *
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
