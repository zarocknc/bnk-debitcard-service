package com.bnk.debitcard.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.bnk.debitcard.config.KafkaConfig;
import com.bnk.debitcard.model.CardState;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.repository.DebitCardRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;

/**
 * Pruebas unitarias del consumidor {@link YankiTransferListener}.
 *
 * <p>Verifica que una transferencia Yanki con tarjetas vinculadas produce eventos
 * {@code bnk.debitcard.movement} (DEBIT para origen, CREDIT para destino), que las
 * tarjetas nulas se omitan y que las tarjetas desconocidas se salten (WARN).</p>
 *
 * @author BNK event-builder
 */
@ExtendWith(MockitoExtension.class)
class YankiTransferListenerTest {

    private static final String FROM_CARD_ID = "card-from";
    private static final String TO_CARD_ID = "card-to";
    private static final String FROM_ACCOUNT_ID = "acc-from";
    private static final String TO_ACCOUNT_ID = "acc-to";

    @Mock
    private DebitCardRepository debitCardRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;

    private YankiTransferListener listener;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        listener = new YankiTransferListener(objectMapper, debitCardRepository, kafkaTemplate);
    }

    private DebitCard sampleCard(String id, String accountId) {
        return DebitCard.builder()
            .id(id)
            .clientId("client-1")
            .cardNumber("DC-" + id)
            .linkedAccountId(accountId)
            .state(CardState.ACTIVE)
            .createdAt(Instant.now())
            .build();
    }

    private String transferJson(String fromCardId, String toCardId, String amount) {
        return "{\"fromPhone\":\"999888777\",\"toPhone\":\"999888000\","
            + "\"amount\":" + amount + ",\"date\":\"2026-08-16T12:00:00Z\","
            + "\"fromDebitCardId\":"
            + (fromCardId == null ? "null" : "\"" + fromCardId + "\"") + ","
            + "\"toDebitCardId\":"
            + (toCardId == null ? "null" : "\"" + toCardId + "\"") + "}";
    }

    @Test
    void onYankiTransferShouldPublishDebitAndCreditWhenBothCardsLinked() {
        given(debitCardRepository.findById(FROM_CARD_ID))
            .willReturn(Mono.just(sampleCard(FROM_CARD_ID, FROM_ACCOUNT_ID)));
        given(debitCardRepository.findById(TO_CARD_ID))
            .willReturn(Mono.just(sampleCard(TO_CARD_ID, TO_ACCOUNT_ID)));

        listener.onYankiTransfer(transferJson(FROM_CARD_ID, TO_CARD_ID, "50.00"));

        // Deben enviarse 2 mensajes: DEBIT para from-card y CREDIT para to-card
        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate, times(2)).send(eq(KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC),
            anyString(), jsonCaptor.capture());
        List<String> payloads = jsonCaptor.getAllValues();
        assertThat(payloads).hasSize(2);

        String debitJson = payloads.stream()
            .filter(j -> j.contains("\"DEBIT\""))
            .findFirst().orElseThrow();
        assertThat(debitJson).contains(FROM_ACCOUNT_ID);
        assertThat(debitJson).doesNotContain(TO_ACCOUNT_ID);

        String creditJson = payloads.stream()
            .filter(j -> j.contains("\"CREDIT\""))
            .findFirst().orElseThrow();
        assertThat(creditJson).contains(TO_ACCOUNT_ID);
        assertThat(creditJson).doesNotContain(FROM_ACCOUNT_ID);
    }

    @Test
    void onYankiTransferShouldPublishOnlyCreditWhenFromCardNull() {
        given(debitCardRepository.findById(TO_CARD_ID))
            .willReturn(Mono.just(sampleCard(TO_CARD_ID, TO_ACCOUNT_ID)));

        listener.onYankiTransfer(transferJson(null, TO_CARD_ID, "30.00"));

        // Solo debe buscar la tarjeta destino (origen null -> no se busca)
        verify(debitCardRepository).findById(TO_CARD_ID);
        verify(debitCardRepository, never()).findById(FROM_CARD_ID);
        verify(kafkaTemplate).send(eq(KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC), eq(TO_CARD_ID),
            anyString());
    }

    @Test
    void onYankiTransferShouldSkipBothWhenNoCardsLinked() {
        listener.onYankiTransfer(transferJson(null, null, "20.00"));

        verify(debitCardRepository, never()).findById(anyString());
        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    void onYankiTransferShouldSkipUnknownCard() {
        given(debitCardRepository.findById("unknown-card")).willReturn(Mono.empty());

        listener.onYankiTransfer(transferJson("unknown-card", null, "10.00"));

        // Tarjeta desconocida -> WARN + salto, sin publicar movimiento
        verify(debitCardRepository).findById("unknown-card");
        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    void onYankiTransferShouldIgnoreInvalidPayload() {
        listener.onYankiTransfer("{not-valid-json");

        verify(debitCardRepository, never()).findById(anyString());
        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }
}
