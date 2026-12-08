FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace
COPY . .
RUN ./gradlew --no-daemon :server:installDist :backup:installDist

FROM eclipse-temurin:25-jre
RUN useradd --system --uid 10001 --create-home fortis \
    && mkdir -p /var/lib/fortis /opt/fortis-backup \
    && chown 10001:10001 /var/lib/fortis /opt/fortis-backup
WORKDIR /app
COPY --from=build --chown=10001:10001 /workspace/server/build/install/server/ ./
COPY --from=build --chown=10001:10001 /workspace/backup/build/install/backup/ /opt/fortis-backup/
USER 10001:10001
# QUIC (UDP) for the KV API, TCP for the health probes. Data lives in /var/lib/fortis.
# Backup CLI lives in /opt/fortis-backup/bin/backup (same image so CronJob needs no second image).
EXPOSE 7443/udp 8081/tcp
VOLUME ["/var/lib/fortis"]
ENTRYPOINT ["/app/bin/server"]
