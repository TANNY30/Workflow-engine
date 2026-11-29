# Multi-stage build for Chronos Kotlin Durable Workflow Server
# Uses Gradle `installDist` so META-INF/services (Flyway + Cloud SQL SocketFactory) stay intact.
FROM gradle:8.10-jdk17 AS builder
WORKDIR /app
COPY build.gradle.kts settings.gradle.kts ./
COPY src ./src
RUN gradle --no-daemon installDist

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
RUN addgroup -S chronos && adduser -S chronos -G chronos
COPY --from=builder /app/build/install/chronos-server /app/chronos-server
USER chronos
EXPOSE 8080
ENV SERVER_HOST=0.0.0.0
ENV SERVER_PORT=8080
ENV JAVA_OPTS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0"
ENTRYPOINT ["/app/chronos-server/bin/chronos-server"]
