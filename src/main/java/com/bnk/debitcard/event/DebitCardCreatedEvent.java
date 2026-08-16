package com.bnk.debitcard.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Payload del evento {@code bnk.debitcard.created} (producido por este servicio).
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DebitCardCreatedEvent {

    /** Identificador de la tarjeta creada. */
    private String cardId;

    /** Identificador del cliente titular. */
    private String clientId;

    /** Número de tarjeta generado. */
    private String cardNumber;

    /** Identificador de la cuenta bancaria vinculada. */
    private String linkedAccountId;
}
