package com.bnk.debitcard.service.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verify;

import com.bnk.debitcard.config.KafkaConfig;
import com.bnk.debitcard.dto.MovementDto;
import com.bnk.debitcard.model.CardState;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.model.DebitMovement;
import com.bnk.debitcard.model.MovementType;
import com.bnk.debitcard.repository.DebitCardRepository;
import com.bnk.debitcard.repository.DebitMovementRepository;
import com.bnk.debitcard.repository.LinkedAccountRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/**
 * Pruebas unitarias de {@link DebitCardServiceImpl} (Mockito + StepVerifier).
 *
 * <p>Se mockean repositorios y {@link KafkaTemplate} (sin broker real). El
 * {@link ObjectMapper} es real (con JavaTimeModule) para validar la serialización.</p>
 *
 * @author BNK event-builder
 */
@ExtendWith(MockitoExtension.class)
class DebitCardServiceImplTest {

    private static final String CARD_ID = "card-1";
    private static final String CLIENT_ID = "client-1";
    private static final String ACCOUNT_ID = "acc-1";

    @Mock
    private DebitCardRepository debitCardRepository;

    @Mock
    private DebitMovementRepository debitMovementRepository;

    @Mock
    private LinkedAccountRepository linkedAccountRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;

    private DebitCardServiceImpl service;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        service = new DebitCardServiceImpl(debitCardRepository, debitMovementRepository,
            linkedAccountRepository, kafkaTemplate, objectMapper);
    }

    private CompletableFuture<SendResult<String, String>> completedSend() {
        CompletableFuture<SendResult<String, String>> future = new CompletableFuture<>();
        future.complete(null);
        return future;
    }

    private DebitCard sampleCard(CardState state) {
        return DebitCard.builder()
            .id(CARD_ID)
            .clientId(CLIENT_ID)
            .cardNumber("DC-test")
            .linkedAccountId(ACCOUNT_ID)
            .state(state)
            .createdAt(Instant.now())
            .build();
    }

    @Test
    void createShouldPublishEventWhenAccountExists() {
        given(linkedAccountRepository.existsById(ACCOUNT_ID)).willReturn(Mono.just(true));
        given(debitCardRepository.save(any(DebitCard.class)))
            .willAnswer(inv -> {
                DebitCard card = inv.getArgument(0);
                card.setId(CARD_ID); // simula que Mongo asigna el id
                return Mono.just(card);
            });
        given(kafkaTemplate.send(anyString(), anyString(), anyString()))
            .willReturn(completedSend());

        StepVerifier.create(service.create(CLIENT_ID, ACCOUNT_ID).toFlowable())
            .expectNextMatches(card -> CardState.ACTIVE == card.getState()
                && ACCOUNT_ID.equals(card.getLinkedAccountId()))
            .verifyComplete();

        verify(kafkaTemplate).send(eq(KafkaConfig.DEBIT_CARD_CREATED_TOPIC), anyString(),
            anyString());
    }

    @Test
    void createShouldReturn400WhenAccountMissing() {
        given(linkedAccountRepository.existsById(ACCOUNT_ID)).willReturn(Mono.just(false));

        StepVerifier.create(service.create(CLIENT_ID, ACCOUNT_ID).toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(400);
            })
            .verify();
    }

    @Test
    void findByIdShouldReturnCardWhenExists() {
        given(debitCardRepository.findById(CARD_ID)).willReturn(Mono.just(sampleCard(CardState.ACTIVE)));

        StepVerifier.create(service.findById(CARD_ID).toFlowable())
            .expectNextMatches(card -> CARD_ID.equals(card.getId()))
            .verifyComplete();
    }

    @Test
    void findByIdShouldReturn404WhenMissing() {
        given(debitCardRepository.findById("missing")).willReturn(Mono.empty());

        StepVerifier.create(service.findById("missing").toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(404);
            })
            .verify();
    }

    @Test
    void findByClientIdShouldReturnCards() {
        DebitCard a = sampleCard(CardState.ACTIVE);
        DebitCard b = sampleCard(CardState.ACTIVE);
        b.setId("card-2");
        given(debitCardRepository.findByClientId(CLIENT_ID)).willReturn(Flux.just(a, b));

        StepVerifier.create(service.findByClientId(CLIENT_ID))
            .expectNextCount(2)
            .verifyComplete();
    }

    @Test
    void addMovementShouldPublishEventWhenCardActive() {
        given(debitCardRepository.findById(CARD_ID)).willReturn(Mono.just(sampleCard(CardState.ACTIVE)));
        given(debitMovementRepository.save(any(DebitMovement.class)))
            .willAnswer(inv -> Mono.just(inv.getArgument(0)));
        given(kafkaTemplate.send(anyString(), anyString(), anyString()))
            .willReturn(completedSend());

        MovementDto dto = MovementDto.builder()
            .amount(new BigDecimal("50.00"))
            .type(MovementType.DEBIT)
            .build();

        StepVerifier.create(service.addMovement(CARD_ID, dto).toFlowable())
            .expectNextMatches(m -> MovementType.DEBIT == m.getType()
                && new BigDecimal("50.00").compareTo(m.getAmount()) == 0)
            .verifyComplete();

        ArgumentCaptor<String> topic = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(topic.capture(), anyString(), anyString());
        assertThat(topic.getValue()).isEqualTo(KafkaConfig.DEBIT_CARD_MOVEMENT_TOPIC);
    }

    @Test
    void addMovementShouldReturn400WhenCardBlocked() {
        given(debitCardRepository.findById(CARD_ID)).willReturn(Mono.just(sampleCard(CardState.BLOCKED)));

        MovementDto dto = MovementDto.builder()
            .amount(new BigDecimal("50.00"))
            .type(MovementType.DEBIT)
            .build();

        StepVerifier.create(service.addMovement(CARD_ID, dto).toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(400);
            })
            .verify();
    }

    @Test
    void addMovementShouldReturn400WhenAmountNotPositive() {
        given(debitCardRepository.findById(CARD_ID)).willReturn(Mono.just(sampleCard(CardState.ACTIVE)));

        MovementDto dto = MovementDto.builder()
            .amount(BigDecimal.ZERO)
            .type(MovementType.DEBIT)
            .build();

        StepVerifier.create(service.addMovement(CARD_ID, dto).toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(400);
            })
            .verify();
    }

    @Test
    void addMovementShouldReturn404WhenCardMissing() {
        given(debitCardRepository.findById("missing")).willReturn(Mono.empty());

        MovementDto dto = MovementDto.builder()
            .amount(new BigDecimal("50.00"))
            .type(MovementType.DEBIT)
            .build();

        StepVerifier.create(service.addMovement("missing", dto).toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(404);
            })
            .verify();
    }

    @Test
    void findMovementsByCardIdShouldReturnMovements() {
        DebitMovement m = DebitMovement.builder()
            .id("m1")
            .cardId(CARD_ID)
            .accountId(ACCOUNT_ID)
            .amount(new BigDecimal("10.00"))
            .type(MovementType.DEBIT)
            .date(Instant.now())
            .build();
        given(debitMovementRepository.findTop10ByCardIdOrderByDateDesc(CARD_ID))
            .willReturn(Flux.just(m));

        StepVerifier.create(service.findMovementsByCardId(CARD_ID))
            .expectNextCount(1)
            .verifyComplete();
    }

    @Test
    void updateStateShouldReturnUpdatedCardWhenExists() {
        given(debitCardRepository.findById(CARD_ID))
            .willReturn(Mono.just(sampleCard(CardState.ACTIVE)));
        given(debitCardRepository.save(any(DebitCard.class)))
            .willAnswer(inv -> Mono.just(inv.getArgument(0)));

        StepVerifier.create(service.updateState(CARD_ID, CardState.BLOCKED).toFlowable())
            .expectNextMatches(card -> CardState.BLOCKED == card.getState())
            .verifyComplete();
    }

    @Test
    void updateStateShouldReturn404WhenCardMissing() {
        given(debitCardRepository.findById("missing")).willReturn(Mono.empty());

        StepVerifier.create(service.updateState("missing", CardState.BLOCKED).toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(404);
            })
            .verify();
    }

    @Test
    void deleteByIdShouldCompleteWhenCardExists() {
        DebitCard existing = sampleCard(CardState.ACTIVE);
        given(debitCardRepository.findById(CARD_ID)).willReturn(Mono.just(existing));
        given(debitCardRepository.delete(any(DebitCard.class))).willReturn(Mono.empty());

        StepVerifier.create(service.deleteById(CARD_ID).toMaybe().toFlowable())
            .verifyComplete();
    }

    @Test
    void deleteByIdShouldReturn404WhenCardMissing() {
        given(debitCardRepository.findById("missing")).willReturn(Mono.empty());

        StepVerifier.create(service.deleteById("missing").toMaybe().toFlowable())
            .expectErrorSatisfies(err -> {
                assertThat(err).isInstanceOf(ResponseStatusException.class);
                assertThat(((ResponseStatusException) err).getStatusCode().value()).isEqualTo(404);
            })
            .verify();
    }
}
