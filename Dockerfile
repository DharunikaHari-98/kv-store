FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
COPY . .
RUN bash ./build.sh

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd -r -u 10001 kv && mkdir /data && chown kv /data
COPY --from=build /app/out/kv-store.jar .
USER 10001
ENV BIND_ADDRESS=0.0.0.0
VOLUME /data
EXPOSE 8100
ENTRYPOINT ["java", "-jar", "kv-store.jar", "serve", "/data", "8100"]
