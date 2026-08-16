package com.bnk.debitcard.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * DTO de entrada para emitir una tarjeta de débito ({@code POST /debit-cards}).
 *
 * @author BNK event-builder
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CreateDebitCardDto {

    /** Identificador del cliente titular (obligatorio). */
    @NotBlank(message = "clientId is required")
    private String clientId;

    /** Identificador de la cuenta bancaria a vincular (obligatorio). */
    @NotBlank(message = "linkedAccountId is required")
    private String linkedAccountId;
}
