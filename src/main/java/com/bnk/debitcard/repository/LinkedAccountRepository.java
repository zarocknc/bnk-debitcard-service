package com.bnk.debitcard.repository;

import com.bnk.debitcard.model.LinkedAccount;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

/**
 * Repositorio reactivo del read-model {@link LinkedAccount}.
 *
 * <p>Se usa {@code existsById} para validar que la cuenta a vincular existe sin llamar
 * por REST a account-service (la clave es {@code accountId}).</p>
 *
 * @author BNK event-builder
 */
public interface LinkedAccountRepository extends ReactiveMongoRepository<LinkedAccount, String> {
}
