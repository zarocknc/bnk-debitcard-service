package com.bnk.debitcard.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Read-model local de cuentas bancarias vinculables.
 *
 * <p>Colección: {@code db_debitcard.linkedAccounts}. Se alimenta del evento Kafka
 * {@code bnk.account.created} para que el servicio de tarjetas pueda validar, sin llamar
 * por REST a account-service, que la cuenta a vincular existe. Al persistirse, el
 * read-model sobrevive reinicios.</p>
 *
 * @author BNK event-builder
 */
@Document(collection = "linkedAccounts")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LinkedAccount {

    /** Identificador de la cuenta bancaria (clave del read-model). */
    @Id
    private String accountId;

    /** Identificador del cliente propietario de la cuenta. */
    private String clientId;

    /** Tipo de cuenta (AHORRO | CORRIENTE | PLAZO_FIJO). */
    private String type;

    /** Número de cuenta generado por account-service. */
    private String number;
}
