package com.bnk.debitcard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

/**
 * Punto de entrada del microservicio <b>bnk-debitcard-service</b> (Parte III).
 *
 * <p>Expone la gestión reactiva de tarjetas de débito vinculadas a cuentas bancarias.
 * Es un servicio WebFlux (controladores con {@code Mono}/{@code Flux}) con lógica de
 * negocio en RxJava 3 y persistencia en MongoDB. La comunicación entre servicios es
 * exclusivamente por eventos Kafka (no hay llamadas REST entre servicios).</p>
 *
 * <p>El auditing de Mongo ({@code createdAt}) se habilita en
 * {@code config/MongoAuditingConfig}, separado para no romper los slice tests.</p>
 *
 * <p>Corre en el puerto {@code 8087} (ver {@code application.yml}) y se registra en
 * Eureka para service discovery.</p>
 *
 * @author BNK event-builder
 */
@EnableDiscoveryClient
@SpringBootApplication
public class DebitCardServiceApplication {

    /**
     * Método {@code main} que arranca la aplicación Spring Boot.
     *
     * @param args argumentos de línea de comandos (opcionales)
     */
    public static void main(String[] args) {
        SpringApplication.run(DebitCardServiceApplication.class, args);
    }
}
