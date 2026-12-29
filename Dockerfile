# Debian 12 and not the newest: the program then also runs on Ubuntu 22.04, RHEL 9 and Amazon Linux 2023.
FROM rust:1-bookworm AS build
WORKDIR /src
# The exact version comes from this file, whatever the base image holds.
COPY rust-toolchain.toml .
RUN rustup toolchain install
COPY . .
# A cache for this Debian version only: files made on a newer one do not load here.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,id=walferry-bookworm,target=/src/target \
    cargo build --release --locked && cp target/release/walferry /walferry && \
    python3 release/licenses.py > /THIRD-PARTY-LICENSES

FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.source="https://github.com/debrajrout/walferry" \
      org.opencontainers.image.description="Postgres change data capture to Kafka" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY LICENSE /LICENSE
COPY --from=build /THIRD-PARTY-LICENSES /THIRD-PARTY-LICENSES
COPY --from=build /walferry /walferry
ENTRYPOINT ["/walferry"]
CMD ["run", "/etc/walferry.toml"]
