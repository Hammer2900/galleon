FROM rust:1.75-slim as builder
WORKDIR /app
COPY . .
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
RUN cargo build --release

FROM debian:bookworm-slim
WORKDIR /app
RUN apt-get update && apt-get install -y libssl3 ca-certificates pcmanfm && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/torrent-bot /app/galleon
CMD ["./galleon"]