FROM rust:1-slim-trixie AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libsqlite3-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

ARG GIT_HASH
ENV GIT_HASH=${GIT_HASH}

COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY benches ./benches
COPY src ./src
COPY frontend ./frontend

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked && cp target/release/hotpot /hotpot

FROM debian:trixie-slim

# Debian slim images don't have certs available.
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libsqlite3-0 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /hotpot /usr/local/bin/hotpot

ENV HOTPOT_HOST=0.0.0.0
ENV HOTPOT_DB=/data/hotpot.sqlite3

ENTRYPOINT ["hotpot"]
CMD ["serve", "--inspect"]

EXPOSE 8080

# REQUIRED (for --strava-webhook)
#  - ENV STRAVA_CLIENT_ID      1234567890
#  - ENV STRAVA_CLIENT_SECRET  abc123
#  - ENV STRAVA_WEBHOOK_SECRET xyz123
#
# RECOMMENDED (for --upload)
#  - ENV HOTPOT_UPLOAD_TOKEN   unset
