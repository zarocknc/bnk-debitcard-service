package com.bnk.debitcard.model;

/**
 * Tipo de movimiento de una tarjeta de débito.
 *
 * <ul>
 *   <li>{@code DEBIT} — cargo a la cuenta vinculada.</li>
 *   <li>{@code CREDIT} — abono a la cuenta vinculada.</li>
 * </ul>
 *
 * @author BNK event-builder
 */
public enum MovementType {
    DEBIT,
    CREDIT
}
