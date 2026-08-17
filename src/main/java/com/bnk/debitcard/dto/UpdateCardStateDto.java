package com.bnk.debitcard.dto;

import com.bnk.debitcard.model.CardState;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * DTO de entrada para actualizar el estado de una tarjeta de débito
 * ({@code PUT /debit-cards/{id}}).
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UpdateCardStateDto {

    /** Nuevo estado de la tarjeta (obligatorio: ACTIVE o BLOCKED). */
    @NotNull(message = "state is required")
    private CardState state;
}
