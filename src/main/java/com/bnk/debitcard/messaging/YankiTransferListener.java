package com.bnk.debitcard.messaging;

import static com.bnk.debitcard.config.KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC;
import static com.bnk.debitcard.config.KafkaConfig.YANKI_TRANSFER_TOPIC;

import com.bnk.debitcard.config.KafkaConfig;
import com.bnk.debitcard.event.DebitMovementEvent;
import com.bnk.debitcard.event.YankiTransferEvent;
import com.bnk.debitcard.model.MovementType;
import com.bnk.debitcard.repository.DebitCardRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Consumidor del evento {@code bnk.yanki.transfer}.
 *
 * <p>Cuando una transferencia Yanki involucra billeteras vinculadas a tarjetas de débito,
 * este listener busca la tarjeta para obtener su {@code linkedAccountId} y publica un
 * evento {@code bnk.debitcard.movement} con tipo DEBIT (origen) y CREDIT (destino).
 * account-service consumirá ese evento para actualizar el saldo de la cuenta principal.</p>
 *
 * <p>Si la billetera no tiene tarjeta vinculada (campo null), se omite. Si la tarjeta no
 * se encuentra en la base local, se loguea un WARN y se salta.</p>
 *
 * @author BNK event-builder
 */
@Component
@RequiredArgsConstructor
public class YankiTransferListener {

    private static final Logger log = LoggerFactory.getLogger(YankiTransferListener.class);

    /** Group id del consumidor (idéntico al definido en {@code application.yml}). */
    public static final String GROUP_ID = "bnk-debitcard-service";

    private final ObjectMapper objectMapper;
    private final DebitCardRepository debitCardRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Procesa un mensaje de {@code bnk.yanki.transfer} y liquida las cuentas vinculadas.
     *
     * @param message payload JSON en String
     */
    @KafkaListener(topics = YANKI_TRANSFER_TOPIC, groupId = GROUP_ID)
    public void onYankiTransfer(String message) {
        try {
            YankiTransferEvent event = objectMapper.readValue(message, YankiTransferEvent.class);

            // Liquidar tarjeta origen (DEBIT) si tiene tarjeta vinculada
            if (event.getFromDebitCardId() != null) {
                settleCard(event.getFromDebitCardId(), event.getAmount(),
                    MovementType.DEBIT, event.getDate());
            }

            // Liquidar tarjeta destino (CREDIT) si tiene tarjeta vinculada
            if (event.getToDebitCardId() != null) {
                settleCard(event.getToDebitCardId(), event.getAmount(),
                    MovementType.CREDIT, event.getDate());
            }
        } catch (JsonProcessingException e) {
            log.error("Failed to deserialize bnk.yanki.transfer event: {}", message, e);
        }
    }

    /**
     * Busca la tarjeta y publica el movimiento {@code bnk.debitcard.movement}
     * (account-service se encarga de liquidar el saldo de la cuenta vinculada).
     *
     * @param cardId identificador de la tarjeta
     * @param amount monto del movimiento
     * @param type   tipo de movimiento (DEBIT o CREDIT)
     * @param date   fecha/hora de la transferencia original
     */
    private void settleCard(String cardId, BigDecimal amount,
                            MovementType type, Instant date) {
        debitCardRepository.findById(cardId)
            .switchIfEmpty(Mono.defer(() -> {
                log.warn("Unknown debit card in yanki transfer settlement, skipping: {}",
                    cardId);
                return Mono.empty();
            }))
            .subscribe(card -> {
                DebitMovementEvent movementEvent = DebitMovementEvent.builder()
                    .cardId(card.getId())
                    .accountId(card.getLinkedAccountId())
                    .amount(amount)
                    .type(type)
                    .date(date)
                    .build();
                try {
                    String json = objectMapper.writeValueAsString(movementEvent);
                    kafkaTemplate.send(DEBIT_CARD_MOVEMENT_TOPIC, card.getId(), json);
                    log.info("Published bnk.debitcard.movement: card={}, type={}, amount={}",
                        card.getId(), type, amount);
                } catch (JsonProcessingException e) {
                    log.error("Failed to serialize bnk.debitcard.movement for card {}: {}",
                        card.getId(), e.getMessage());
                }
            }, error -> log.error("Failed to settle debit card {} in yanki transfer: {}",
                cardId, error.getMessage()));
    }
}
