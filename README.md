# bnk-debitcard-service

Microservicio de **tarjetas de débito** de la plataforma BNK (Parte III). Emite tarjetas
vinculadas a cuentas bancarias y registra movimientos, todo de forma **event-driven**: la
comunicación entre servicios es exclusivamente por **Apache Kafka** (no hay REST entre
servicios).

| Propiedad     | Valor                                                                 |
|---------------|-----------------------------------------------------------------------|
| Puerto        | `8087`                                                                |
| Stack         | Spring Boot 4.1.0 · Spring Cloud 2025.1.2 · Java 17 · WebFlux · RxJava 3 · Reactive Mongo · Kafka |
| Paquete base  | `com.bnk.debitcard`                                                   |
| Base de datos | `db_debitcard`                                                        |
| OpenAPI / UI  | `/v3/api-docs` · `/swagger-ui.html`                                   |

## Endpoints (REST — entrada vía gateway)

| Método | Ruta                            | Descripción                                  | Respuesta          |
|--------|---------------------------------|----------------------------------------------|--------------------|
| POST   | `/debit-cards`                  | Emitir tarjeta (valida cuenta en read-model) | `201` + `Location` |
| GET    | `/debit-cards/{id}`             | Buscar tarjeta por id                        | `200` / `404`      |
| GET    | `/debit-cards?clientId=`        | Listar tarjetas de un cliente                | `200` (`Flux`)     |
| POST   | `/debit-cards/{id}/movements`   | Registrar movimiento (tarjeta ACTIVE, monto>0) | `201` + `Location` |
| GET    | `/debit-cards/{id}/movements`   | Últimos 10 movimientos (desc por fecha)      | `200` (`Flux`)     |

## Kafka

| Rol      | Tópico                   | Payload                                                              |
|----------|--------------------------|----------------------------------------------------------------------|
| CONSUMER | `bnk.account.created`    | `{accountId, clientId, type, number}` → alimenta read-model `linkedAccounts` |
| PRODUCER | `bnk.debitcard.created`  | `{cardId, clientId, cardNumber, linkedAccountId}`                    |
| PRODUCER | `bnk.debitcard.movement` | `{cardId, accountId, amount, type, date}`                            |

- Payloads JSON-String vía Jackson (`StringSerializer` / `StringDeserializer`).
- Group id: `bnk-debitcard-service`.
- Declaración de tópicos en `config/KafkaConfig` (1 partición, replicación 1).

## Estructura

```
com.bnk.debitcard
├── DebitCardServiceApplication   (@SpringBootApplication + @EnableDiscoveryClient)
├── controller/DebitCardController (WebFlux: Mono/Flux)
├── service/DebitCardService       (interfaz)
├── service/impl/DebitCardServiceImpl (RxJava 3: Single/Flowable)
├── repository/DebitCardRepository · DebitMovementRepository · LinkedAccountRepository
├── model/DebitCard · DebitMovement · LinkedAccount · CardState · MovementType
├── dto/CreateDebitCardDto · MovementDto
├── event/AccountCreatedEvent · DebitCardCreatedEvent · DebitMovementEvent
├── messaging/AccountEventsListener (@KafkaListener)
└── config/KafkaConfig · MongoAuditingConfig
```

## Build & run

```bash
mvn -q -B -DskipTests clean package     # genera target/bnk-debitcard-service-*.jar
java -jar target/bnk-debitcard-service-*.jar
```

## Tests

```bash
mvn -B test                 # unit + @WebFluxTest (WebTestClient), sin broker real
mvn -B jacoco:report        # cobertura en target/site/jacoco/
```

## Notas

- No se usa `@Query` ni SQL dinámico: consultas derivadas (`findByClientId`,
  `findTop10ByCardIdOrderByDateDesc`).
- DI por constructor vía Lombok `@RequiredArgsConstructor`.
- El read-model `linkedAccounts` se persiste para sobrevivir reinicios.
