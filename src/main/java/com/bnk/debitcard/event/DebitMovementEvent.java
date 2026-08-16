package com.bnk.debitcard.event;

import com.bnk.debitcard.model.MovementType;
import java.math.BigDecimal;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Payload del evento {@code bnk.debitcard.movement} (producido por este servicio).
 *
 * <p>account-service lo consumirá en una fase posterior para debitar/abonar la cuenta
 * vinculada.</p>
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DebitMovementEvent {

    /** Identificador de la tarjeta. */
    private String cardId;

    /** Identificador de la cuenta afectada. */
    private String accountId;

    /** Monto del movimiento. */
    private BigDecimal amount;

    /** Tipo de movimiento. */
    private MovementType type;

    /** Fecha/hora del movimiento. */
    private Instant date;
}
