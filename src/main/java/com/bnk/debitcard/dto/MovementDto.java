package com.bnk.debitcard.dto;

import com.bnk.debitcard.model.MovementType;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * DTO de entrada para registrar un movimiento ({@code POST /debit-cards/{id}/movements}).
 *
 * <p>La validación de negocio (monto &gt; 0, tarjeta activa) se hace en la capa de
 * servicio; aquí solo se exige presencia de campos.</p>
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MovementDto {

    /** Monto del movimiento (obligatorio; &gt; 0 se valida en servicio). */
    @NotNull(message = "amount is required")
    private BigDecimal amount;

    /** Tipo de movimiento (obligatorio). */
    @NotNull(message = "type is required")
    private MovementType type;
}
