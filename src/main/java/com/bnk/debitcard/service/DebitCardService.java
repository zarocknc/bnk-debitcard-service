package com.bnk.debitcard.service;

import com.bnk.debitcard.dto.MovementDto;
import com.bnk.debitcard.model.CardState;
import com.bnk.debitcard.model.DebitCard;
import com.bnk.debitcard.model.DebitMovement;
import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Single;

/**
 * Contrato del servicio de tarjetas de débito (capa de negocio en RxJava 3).
 *
 * <p>Los métodos devuelven tipos reactivos de RxJava; los adaptadores hacia Reactor se
 * aplican en el controlador y en la frontera con el repositorio.</p>
 *
 * @author BNK event-builder
 */
public interface DebitCardService {

    /**
     * Emite una tarjeta de débito vinculada a una cuenta.
     *
     * <p>Valida que la cuenta exista en el read-model {@code linkedAccounts}; si no,
     * devuelve error 400. Al persistir, publica {@code bnk.debitcard.created}.</p>
     *
     * @param clientId        identificador del cliente titular
     * @param linkedAccountId identificador de la cuenta a vincular
     * @return {@code Single} con la tarjeta persistida
     */
    Single<DebitCard> create(String clientId, String linkedAccountId);

    /**
     * Busca una tarjeta por id.
     *
     * @param id identificador de la tarjeta
     * @return {@code Single} con la tarjeta, o error 404 si no existe
     */
    Single<DebitCard> findById(String id);

    /**
     * Lista las tarjetas de un cliente.
     *
     * @param clientId identificador del cliente
     * @return {@code Flowable} con las tarjetas del cliente
     */
    Flowable<DebitCard> findByClientId(String clientId);

    /**
     * Registra un movimiento sobre una tarjeta.
     *
     * <p>Valida que la tarjeta esté ACTIVE y que el monto sea &gt; 0. Al persistir,
     * publica {@code bnk.debitcard.movement}.</p>
     *
     * @param cardId identificador de la tarjeta
     * @param dto    monto y tipo del movimiento
     * @return {@code Single} con el movimiento persistido
     */
    Single<DebitMovement> addMovement(String cardId, MovementDto dto);

    /**
     * Lista los últimos 10 movimientos de una tarjeta (descendentes por fecha).
     *
     * @param cardId identificador de la tarjeta
     * @return {@code Flowable} con los movimientos
     */
    Flowable<DebitMovement> findMovementsByCardId(String cardId);

    /**
     * Actualiza el estado de una tarjeta de débito (ACTIVE o BLOCKED).
     *
     * @param id    identificador de la tarjeta
     * @param state nuevo estado
     * @return {@code Single} con la tarjeta actualizada, o error 404 si no existe
     */
    Single<DebitCard> updateState(String id, CardState state);

    /**
     * Elimina una tarjeta de débito por id.
     *
     * <p>Los movimientos se conservan (diseño documentado).</p>
     *
     * @param id identificador de la tarjeta
     * @return {@code Completable} que completa al eliminar, o error 404 si no existe
     */
    Completable deleteById(String id);
}
