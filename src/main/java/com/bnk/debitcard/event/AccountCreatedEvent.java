package com.bnk.debitcard.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Payload del evento {@code bnk.account.created} (producido por account-service).
 *
 * <p>El servicio de tarjetas lo consume para actualizar su read-model
 * {@code linkedAccounts}.</p>
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountCreatedEvent {

    /** Identificador de la cuenta creada. */
    private String accountId;

    /** Identificador del cliente propietario. */
    private String clientId;

    /** Tipo de cuenta (nombre del enum). */
    private String type;

    /** Número de cuenta generado. */
    private String number;
}
