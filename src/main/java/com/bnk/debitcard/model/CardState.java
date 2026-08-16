package com.bnk.debitcard.model;

/**
 * Estado de una tarjeta de débito.
 *
 * <ul>
 *   <li>{@code ACTIVE} — operativa (puede registrar movimientos).</li>
 *   <li>{@code BLOCKED} — bloqueada (rechaza movimientos).</li>
 * </ul>
 *
 * @author BNK event-builder
 */
public enum CardState {
    ACTIVE,
    BLOCKED
}
