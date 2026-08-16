package com.bnk.debitcard.model;

import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Documento Mongo que representa una tarjeta de débito.
 *
 * <p>Colección: {@code db_debitcard.debitCards}. El campo {@code linkedAccountId} es una
 * referencia lógica a la cuenta bancaria titular ({@code db_account.bankAccounts}).</p>
 *
 * @author BNK event-builder
 */
@Document(collection = "debitCards")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DebitCard {

    /** Identificador único de la tarjeta (asignado por Mongo). */
    @Id
    private String id;

    /** Identificador del cliente titular (ref. lógica a {@code db_client}). */
    private String clientId;

    /** Número de tarjeta generado internamente (p. ej. {@code DC-<UUID>}). */
    private String cardNumber;

    /** Identificador de la cuenta bancaria vinculada (ref. lógica a {@code db_account}). */
    private String linkedAccountId;

    /** Estado de la tarjeta: ACTIVE o BLOCKED. */
    private CardState state;

    /** Fecha de creación (auto-gestionada por Mongo Auditing). */
    @CreatedDate
    private Instant createdAt;
}
