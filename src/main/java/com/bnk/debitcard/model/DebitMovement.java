package com.bnk.debitcard.model;

import java.math.BigDecimal;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Documento Mongo que representa un movimiento de una tarjeta de débito.
 *
 * <p>Colección: {@code db_debitcard.debitMovements}. Cada movimiento referencia la
 * tarjeta ({@code cardId}) y la cuenta vinculada afectada ({@code accountId}).</p>
 *
 * @author BNK event-builder
 */
@Document(collection = "debitMovements")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DebitMovement {

    /** Identificador único del movimiento (asignado por Mongo). */
    @Id
    private String id;

    /** Identificador de la tarjeta de débito. */
    private String cardId;

    /** Identificador de la cuenta bancaria afectada. */
    private String accountId;

    /** Monto del movimiento (siempre &gt; 0). */
    private BigDecimal amount;

    /** Tipo de movimiento: DEBIT o CREDIT. */
    private MovementType type;

    /** Fecha/hora del movimiento. */
    private Instant date;
}
