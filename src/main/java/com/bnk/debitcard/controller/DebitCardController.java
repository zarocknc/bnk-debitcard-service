package com.bnk.debitcard.controller;

import com.bnk.debitcard.dto.CreateDebitCardDto;
import com.bnk.debitcard.dto.MovementDto;
import com.bnk.debitcard.dto.UpdateCardStateDto;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.model.DebitMovement;
import com.bnk.debitcard.service.DebitCardService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Controlador REST reactivo del recurso {@code /debit-cards}.
 *
 * <p>Estos endpoints son la puerta de entrada vía gateway; la comunicación con otros
 * servicios (account-service, yanki-service) es exclusivamente por Kafka.</p>
 *
 * @author BNK event-builder
 */
@RestController
@RequestMapping("/debit-cards")
@RequiredArgsConstructor
@Tag(name = "Debit Cards", description = "Tarjetas de débito vinculadas a cuentas (Parte III)")
public class DebitCardController {

    private final DebitCardService service;

    /**
     * Emite una tarjeta de débito.
     *
     * @param dto cliente titular y cuenta a vincular
     * @return {@code 201 Created} con la tarjeta persistida y cabecera {@code Location}
     */
    @PostMapping
    @Operation(summary = "Emitir tarjeta de débito",
        description = "Valida la cuenta en el read-model y publica bnk.debitcard.created")
    public Mono<ResponseEntity<DebitCard>> create(@Valid @RequestBody CreateDebitCardDto dto) {
        return Mono.from(service.create(dto.getClientId(), dto.getLinkedAccountId()).toFlowable())
            .map(saved -> ResponseEntity
                .created(URI.create("/debit-cards/" + saved.getId()))
                .body(saved));
    }

    /**
     * Busca una tarjeta por id.
     *
     * @param id identificador de la tarjeta
     * @return {@code 200 OK} con la tarjeta, o {@code 404 Not Found}
     */
    @GetMapping("/{id}")
    @Operation(summary = "Buscar tarjeta por id", description = "Devuelve 404 si no existe")
    public Mono<DebitCard> findById(@PathVariable String id) {
        return Mono.from(service.findById(id).toFlowable());
    }

    /**
     * Lista las tarjetas de un cliente.
     *
     * @param clientId identificador del cliente
     * @return {@code 200 OK} con la lista de tarjetas
     */
    @GetMapping
    @Operation(summary = "Listar tarjetas por cliente",
        description = "Devuelve las tarjetas de débito del cliente indicado")
    public Flux<DebitCard> findByClientId(@RequestParam String clientId) {
        return Flux.from(service.findByClientId(clientId));
    }

    /**
     * Registra un movimiento sobre una tarjeta.
     *
     * @param id  identificador de la tarjeta
     * @param dto monto y tipo del movimiento
     * @return {@code 201 Created} con el movimiento persistido y cabecera {@code Location}
     */
    @PostMapping("/{id}/movements")
    @Operation(summary = "Registrar movimiento",
        description = "Valida tarjeta activa y monto > 0; publica bnk.debitcard.movement")
    public Mono<ResponseEntity<DebitMovement>> addMovement(@PathVariable String id,
                                                           @Valid @RequestBody MovementDto dto) {
        return Mono.from(service.addMovement(id, dto).toFlowable())
            .map(saved -> ResponseEntity
                .created(URI.create("/debit-cards/" + id + "/movements/" + saved.getId()))
                .body(saved));
    }

    /**
     * Lista los últimos 10 movimientos de una tarjeta.
     *
     * @param id identificador de la tarjeta
     * @return {@code 200 OK} con la lista de movimientos
     */
    @GetMapping("/{id}/movements")
    @Operation(summary = "Listar movimientos",
        description = "Devuelve los últimos 10 movimientos (más recientes primero)")
    public Flux<DebitMovement> findMovementsByCardId(@PathVariable String id) {
        return Flux.from(service.findMovementsByCardId(id));
    }

    /**
     * Actualiza el estado de una tarjeta de débito (ACTIVE o BLOCKED).
     *
     * @param id  identificador de la tarjeta
     * @param dto nuevo estado
     * @return {@code 200 OK} con la tarjeta actualizada, o {@code 404 Not Found}
     */
    @PutMapping("/{id}")
    @Operation(summary = "Actualizar estado de tarjeta",
        description = "Permite cambiar el estado a ACTIVE o BLOCKED")
    public Mono<DebitCard> updateState(@PathVariable String id,
                                       @Valid @RequestBody UpdateCardStateDto dto) {
        return Mono.from(service.updateState(id, dto.getState()).toFlowable());
    }

    /**
     * Elimina una tarjeta de débito por id.
     *
     * <p>Los movimientos se conservan (diseño documentado).</p>
     *
     * @param id identificador de la tarjeta
     * @return {@code 204 No Content} o {@code 404 Not Found}
     */
    @DeleteMapping("/{id}")
    @Operation(summary = "Eliminar tarjeta",
        description = "Elimina la tarjeta; los movimientos se conservan en la colección")
    public Mono<ResponseEntity<Void>> deleteById(@PathVariable String id) {
        return Mono.from(service.deleteById(id).toMaybe().toFlowable()).then(
            Mono.just(ResponseEntity.noContent().build()));
    }
}
