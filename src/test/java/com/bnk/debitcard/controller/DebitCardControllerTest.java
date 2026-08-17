package com.bnk.debitcard.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;

import com.bnk.debitcard.dto.CreateDebitCardDto;
import com.bnk.debitcard.dto.MovementDto;
import com.bnk.debitcard.dto.UpdateCardStateDto;
import com.bnk.debitcard.messaging.AccountEventsListener;
import com.bnk.debitcard.messaging.YankiTransferListener;
import com.bnk.debitcard.model.CardState;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.model.DebitMovement;
import com.bnk.debitcard.model.MovementType;
import com.bnk.debitcard.service.DebitCardService;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.server.ResponseStatusException;

/**
 * Pruebas del {@link DebitCardController} con {@code @WebFluxTest} + {@code WebTestClient}.
 *
 * <p>Se mockea el servicio (y {@link KafkaTemplate}/{@link AccountEventsListener} para no
 * tocar el broker). Sin infraestructura Kafka real.</p>
 *
 * @author BNK event-builder
 */
@WebFluxTest(DebitCardController.class)
class DebitCardControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private DebitCardService service;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    private AccountEventsListener accountEventsListener;

    @MockitoBean
    private YankiTransferListener yankiTransferListener;

    private DebitCard sampleCard() {
        return DebitCard.builder()
            .id("card-1")
            .clientId("client-1")
            .cardNumber("DC-test")
            .linkedAccountId("acc-1")
            .state(CardState.ACTIVE)
            .createdAt(Instant.now())
            .build();
    }

    private DebitMovement sampleMovement() {
        return DebitMovement.builder()
            .id("mov-1")
            .cardId("card-1")
            .accountId("acc-1")
            .amount(new BigDecimal("50.00"))
            .type(MovementType.DEBIT)
            .date(Instant.now())
            .build();
    }

    private CreateDebitCardDto validCreateDto() {
        return CreateDebitCardDto.builder()
            .clientId("client-1")
            .linkedAccountId("acc-1")
            .build();
    }

    private MovementDto validMovementDto() {
        return MovementDto.builder()
            .amount(new BigDecimal("50.00"))
            .type(MovementType.DEBIT)
            .build();
    }

    @Test
    void createShouldReturn201WithLocation() {
        given(service.create(eq("client-1"), eq("acc-1"))).willReturn(Single.just(sampleCard()));

        webTestClient.post().uri("/debit-cards")
            .bodyValue(validCreateDto())
            .exchange()
            .expectStatus().isCreated()
            .expectHeader().valueEquals("Location", "/debit-cards/card-1")
            .expectBody()
            .jsonPath("$.id").isEqualTo("card-1")
            .jsonPath("$.state").isEqualTo("ACTIVE");
    }

    @Test
    void createShouldReturn400WhenAccountMissing() {
        given(service.create(eq("client-1"), eq("acc-1")))
            .willReturn(Single.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "Account not found in read model: acc-1")));

        webTestClient.post().uri("/debit-cards")
            .bodyValue(validCreateDto())
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    void createShouldReturn400WhenInvalidInput() {
        CreateDebitCardDto invalid = validCreateDto();
        invalid.setClientId(""); // viola @NotBlank

        webTestClient.post().uri("/debit-cards")
            .bodyValue(invalid)
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    void findByIdShouldReturn200() {
        given(service.findById("card-1")).willReturn(Single.just(sampleCard()));

        webTestClient.get().uri("/debit-cards/card-1")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.id").isEqualTo("card-1");
    }

    @Test
    void findByIdShouldReturn404WhenMissing() {
        given(service.findById("missing"))
            .willReturn(Single.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                "Debit card not found: missing")));

        webTestClient.get().uri("/debit-cards/missing")
            .exchange()
            .expectStatus().isNotFound();
    }

    @Test
    void findByClientIdShouldReturn200WithList() {
        DebitCard a = sampleCard();
        DebitCard b = sampleCard();
        b.setId("card-2");
        given(service.findByClientId("client-1")).willReturn(Flowable.just(a, b));

        webTestClient.get().uri("/debit-cards?clientId=client-1")
            .exchange()
            .expectStatus().isOk()
            .expectBodyList(DebitCard.class)
            .hasSize(2);
    }

    @Test
    void addMovementShouldReturn201WithLocation() {
        given(service.addMovement(eq("card-1"), any(MovementDto.class)))
            .willReturn(Single.just(sampleMovement()));

        webTestClient.post().uri("/debit-cards/card-1/movements")
            .bodyValue(validMovementDto())
            .exchange()
            .expectStatus().isCreated()
            .expectHeader().valueEquals("Location", "/debit-cards/card-1/movements/mov-1")
            .expectBody()
            .jsonPath("$.amount").isEqualTo(50.00);
    }

    @Test
    void addMovementShouldReturn400WhenCardBlocked() {
        given(service.addMovement(eq("card-1"), any(MovementDto.class)))
            .willReturn(Single.error(new ResponseStatusException(HttpStatus.BAD_REQUEST,
                "Debit card is not active: card-1")));

        webTestClient.post().uri("/debit-cards/card-1/movements")
            .bodyValue(validMovementDto())
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    void addMovementShouldReturn400WhenInvalidInput() {
        MovementDto invalid = validMovementDto();
        invalid.setAmount(null); // viola @NotNull

        webTestClient.post().uri("/debit-cards/card-1/movements")
            .bodyValue(invalid)
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    void findMovementsByCardIdShouldReturn200WithList() {
        given(service.findMovementsByCardId("card-1")).willReturn(Flowable.just(sampleMovement()));

        webTestClient.get().uri("/debit-cards/card-1/movements")
            .exchange()
            .expectStatus().isOk()
            .expectBodyList(DebitMovement.class)
            .hasSize(1);
    }

    @Test
    void updateStateShouldReturn200() {
        DebitCard blocked = sampleCard();
        blocked.setState(CardState.BLOCKED);
        given(service.updateState(eq("card-1"), eq(CardState.BLOCKED)))
            .willReturn(Single.just(blocked));

        webTestClient.put().uri("/debit-cards/card-1")
            .bodyValue(UpdateCardStateDto.builder().state(CardState.BLOCKED).build())
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.state").isEqualTo("BLOCKED");
    }

    @Test
    void updateStateShouldReturn404WhenMissing() {
        given(service.updateState(eq("missing"), eq(CardState.BLOCKED)))
            .willReturn(Single.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                "Debit card not found: missing")));

        webTestClient.put().uri("/debit-cards/missing")
            .bodyValue(UpdateCardStateDto.builder().state(CardState.BLOCKED).build())
            .exchange()
            .expectStatus().isNotFound();
    }

    @Test
    void updateStateShouldReturn400WhenInvalidInput() {
        webTestClient.put().uri("/debit-cards/card-1")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("{\"state\": null}")
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    void deleteByIdShouldReturn204() {
        given(service.deleteById("card-1")).willReturn(Completable.complete());

        webTestClient.delete().uri("/debit-cards/card-1")
            .exchange()
            .expectStatus().isNoContent();
    }

    @Test
    void deleteByIdShouldReturn404WhenMissing() {
        given(service.deleteById("missing"))
            .willReturn(Completable.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                "Debit card not found: missing")));

        webTestClient.delete().uri("/debit-cards/missing")
            .exchange()
            .expectStatus().isNotFound();
    }
}
