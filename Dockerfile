# Imagen base: JRE 17 (Alpine, ligera).
FROM eclipse-temurin:17-jre-alpine

# Etiquetas informativas.
LABEL maintainer="BNK event-builder"
LABEL description="Debit card microservice linked to bank accounts (Part III, Kafka event-driven)"

WORKDIR /app

# Copia el jar generado por `mvn package` (spring-boot-maven-plugin).
COPY target/bnk-debitcard-service-*.jar /app/app.jar

# Debit Card Service escucha en 8087.
EXPOSE 8087

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
