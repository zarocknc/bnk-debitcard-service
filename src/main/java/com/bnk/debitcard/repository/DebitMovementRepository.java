package com.bnk.debitcard.repository;

import com.bnk.debitcard.model.DebitMovement;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Flux;

/**
 * Repositorio reactivo de {@link DebitMovement}.
 *
 * <p>No se usan anotaciones {@code @Query}: solo métodos derivados y herencia de
 * {@link ReactiveMongoRepository}.</p>
 *
 * @author BNK event-builder
 */
public interface DebitMovementRepository extends ReactiveMongoRepository<DebitMovement, String> {

    /**
     * Devuelve los últimos 10 movimientos de una tarjeta, ordenados por fecha descendente.
     *
     * @param cardId identificador de la tarjeta
     * @return {@code Flux} con hasta 10 movimientos (más recientes primero)
     */
    Flux<DebitMovement> findTop10ByCardIdOrderByDateDesc(String cardId);
}
