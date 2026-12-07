# Build context: pipeline/  (docker compose: service normalizer)
FROM gradle:8.10.2-jdk17 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/home/gradle/.gradle \
    gradle :normalize-streams:installDist --no-daemon --console=plain -x test

FROM eclipse-temurin:17-jre
COPY --from=build /src/normalize-streams/build/install/normalize-streams /app
# bảng S9 (_dim_out/) mount vào /refs
ENV REF_DIR=/refs
ENTRYPOINT ["/app/bin/normalize-streams"]
