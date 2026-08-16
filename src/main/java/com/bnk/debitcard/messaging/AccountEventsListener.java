package com.bnk.debitcard.messaging;

import com.bnk.debitcard.config.KafkaConfig;
import com.bnk.debitcard.event.AccountCreatedEvent;
import com.bnk.debitcard.model.LinkedAccount;
import com.bnk.debitcard.repository.LinkedAccountRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumidor del evento {@code bnk.account.created}.
 *
 * <p>Actualiza el read-model local {@code linkedAccounts} (colección persistida) para que
 * la emisión de tarjetas pueda validar cuentas sin llamar por REST a account-service.</p>
 *
 * @author BNK event-builder
 */
@Component
@RequiredArgsConstructor
public class AccountEventsListener {

    private static final Logger log = LoggerFactory.getLogger(AccountEventsListener.class);

    /** Group id del consumidor (idéntico al definido en {@code application.yml}). */
    public static final String GROUP_ID = "bnk-debitcard-service";

    private final ObjectMapper objectMapper;
    private final LinkedAccountRepository linkedAccountRepository;

    /**
     * Procesa un mensaje de {@code bnk.account.created} y persiste la cuenta en el
     * read-model (upsert por {@code accountId}).
     *
     * @param message payload JSON en String
     */
    @KafkaListener(topics = KafkaConfig.ACCOUNT_CREATED_TOPIC, groupId = GROUP_ID)
    public void onAccountCreated(String message) {
        try {
            AccountCreatedEvent event = objectMapper.readValue(message, AccountCreatedEvent.class);
            LinkedAccount account = LinkedAccount.builder()
                .accountId(event.getAccountId())
                .clientId(event.getClientId())
                .type(event.getType())
                .number(event.getNumber())
                .build();
            linkedAccountRepository.save(account).subscribe();
        } catch (JsonProcessingException e) {
            log.error("Failed to deserialize bnk.account.created event: {}", message, e);
        }
    }
}
