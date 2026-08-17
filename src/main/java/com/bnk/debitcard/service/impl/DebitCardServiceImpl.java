package com.bnk.debitcard.service.impl;

import static com.bnk.debitcard.config.KafkaConfig.DEBIT_CARD_CREATED_TOPIC;
import static com.bnk.debitcard.config.KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC;

import com.bnk.debitcard.dto.MovementDto;
import com.bnk.debitcard.event.DebitCardCreatedEvent;
import com.bnk.debitcard.event.DebitMovementEvent;
import com.bnk.debitcard.model.CardState;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.model.DebitMovement;
import com.bnk.debitcard.repository.DebitCardRepository;
import com.bnk.debitcard.repository.DebitMovementRepository;
import com.bnk.debitcard.repository.LinkedAccountRepository;
import com.bnk.debitcard.service.DebitCardService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/**
 * Implementación del {@link DebitCardService}.
 *
 * <p>Adapta los tipos Reactor del repositorio a RxJava 3 ({@code Single}/{@code Flowable})
 * en la frontera repositorio ↔ servicio. Los eventos se publican serializando el payload
 * a JSON-String con {@link ObjectMapper} y enviándolo vía {@link KafkaTemplate}.</p>
 *
 * @author BNK event-builder
 */
@Service
@RequiredArgsConstructor
public class DebitCardServiceImpl implements DebitCardService {

    private final DebitCardRepository debitCardRepository;
    private final DebitMovementRepository debitMovementRepository;
    private final LinkedAccountRepository linkedAccountRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DebitCard> create(String clientId, String linkedAccountId) {
        return Single.fromPublisher(linkedAccountRepository.existsById(linkedAccountId))
            .flatMap(exists -> {
                if (!exists) {
                    return Single.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Account not found in read model: " + linkedAccountId));
                }
                DebitCard card = DebitCard.builder()
                    .clientId(clientId)
                    .cardNumber(generateCardNumber())
                    .linkedAccountId(linkedAccountId)
                    .state(CardState.ACTIVE)
                    .build();
                return Single.fromPublisher(debitCardRepository.save(card))
                    .flatMap(saved -> publishDebitCardCreated(saved).andThen(Single.just(saved)));
            });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DebitCard> findById(String id) {
        return Single.fromPublisher(debitCardRepository.findById(id))
            .onErrorResumeNext(e -> {
                if (e instanceof NoSuchElementException) {
                    return Single.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Debit card not found: " + id));
                }
                return Single.error(e);
            });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Flowable<DebitCard> findByClientId(String clientId) {
        return Flowable.fromPublisher(debitCardRepository.findByClientId(clientId));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DebitMovement> addMovement(String cardId, MovementDto dto) {
        return findById(cardId)
            .flatMap(card -> {
                if (card.getState() != CardState.ACTIVE) {
                    return Single.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Debit card is not active: " + cardId));
                }
                if (dto.getAmount() == null
                    || dto.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
                    return Single.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Amount must be greater than zero"));
                }
                DebitMovement movement = DebitMovement.builder()
                    .cardId(cardId)
                    .accountId(card.getLinkedAccountId())
                    .amount(dto.getAmount())
                    .type(dto.getType())
                    .date(Instant.now())
                    .build();
                return Single.fromPublisher(debitMovementRepository.save(movement))
                    .flatMap(saved -> publishMovement(saved).andThen(Single.just(saved)));
            });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Flowable<DebitMovement> findMovementsByCardId(String cardId) {
        return Flowable.fromPublisher(
            debitMovementRepository.findTop10ByCardIdOrderByDateDesc(cardId));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<DebitCard> updateState(String id, CardState state) {
        return findById(id)
            .flatMap(card -> {
                card.setState(state);
                return Single.fromPublisher(debitCardRepository.save(card));
            });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Completable deleteById(String id) {
        return findById(id)
            .flatMapCompletable(card ->
                Completable.fromPublisher(debitCardRepository.delete(card)));
    }

    /**
     * Genera un número de tarjeta único.
     *
     * @return número de tarjeta con prefijo {@code DC-}
     */
    private String generateCardNumber() {
        return "DC-" + UUID.randomUUID();
    }

    /**
     * Publica el evento {@code bnk.debitcard.created}.
     *
     * @param card tarjeta recién creada
     * @return {@code Completable} que completa cuando el envío se confirma
     */
    private Completable publishDebitCardCreated(DebitCard card) {
        DebitCardCreatedEvent event = DebitCardCreatedEvent.builder()
            .cardId(card.getId())
            .clientId(card.getClientId())
            .cardNumber(card.getCardNumber())
            .linkedAccountId(card.getLinkedAccountId())
            .build();
        return publish(DEBIT_CARD_CREATED_TOPIC, card.getId(), event);
    }

    /**
     * Publica el evento {@code bnk.debitcard.movement}.
     *
     * @param movement movimiento recién registrado
     * @return {@code Completable} que completa cuando el envío se confirma
     */
    private Completable publishMovement(DebitMovement movement) {
        DebitMovementEvent event = DebitMovementEvent.builder()
            .cardId(movement.getCardId())
            .accountId(movement.getAccountId())
            .amount(movement.getAmount())
            .type(movement.getType())
            .date(movement.getDate())
            .build();
        return publish(DEBIT_CARD_MOVEMENT_TOPIC, movement.getCardId(), event);
    }

    /**
     * Serializa el payload a JSON-String y lo envía al tópico indicado.
     *
     * @param topic   nombre del tópico
     * @param key     clave del mensaje
     * @param payload objeto a serializar
     * @return {@code Completable} que completa cuando el envío se confirma
     */
    private Completable publish(String topic, String key, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            return Completable.fromFuture(kafkaTemplate.send(topic, key, json));
        } catch (JsonProcessingException e) {
            return Completable.error(e);
        }
    }
}
