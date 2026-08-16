package com.bnk.debitcard.repository;

import com.bnk.debitcard.model.DebitCard;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Flux;

/**
 * Repositorio reactivo de {@link DebitCard}.
 *
 * <p>No se usan anotaciones {@code @Query}: solo métodos derivados y herencia de
 * {@link ReactiveMongoRepository}.</p>
 *
 * @author BNK event-builder
 */
public interface DebitCardRepository extends ReactiveMongoRepository<DebitCard, String> {

    /**
     * Lista las tarjetas de débito de un cliente.
     *
     * @param clientId identificador del cliente
     * @return {@code Flux} con las tarjetas del cliente
     */
    Flux<DebitCard> findByClientId(String clientId);
}
