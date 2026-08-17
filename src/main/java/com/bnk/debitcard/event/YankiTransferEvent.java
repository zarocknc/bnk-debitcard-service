package com.bnk.debitcard.event;

import java.math.BigDecimal;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Payload del evento {@code bnk.yanki.transfer} (producido por yanki-service).
 *
 * <p>Este servicio lo consume para liquidar los movimientos en las cuentas vinculadas a
 * las tarjetas de débito asociadas a las billeteras origen y destino.</p>
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class YankiTransferEvent {

    /** Teléfono de la billetera origen. */
    private String fromPhone;

    /** Teléfono de la billetera destino. */
    private String toPhone;

    /** Monto transferido. */
    private BigDecimal amount;

    /** Fecha/hora de la transferencia. */
    private Instant date;

    /** Identificador de la tarjeta de débito vinculada a la billetera origen (nullable). */
    private String fromDebitCardId;

    /** Identificador de la tarjeta de débito vinculada a la billetera destino (nullable). */
    private String toDebitCardId;
}
