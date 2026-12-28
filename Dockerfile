# syntax=docker/dockerfile:1
FROM rust:1-trixie AS build
WORKDIR /src
# The exact version comes from this file, whatever the base image holds.
COPY rust-toolchain.toml .
RUN rustup toolchain install
COPY . .
ARG FEATURES=""
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked --features "$FEATURES" && cp target/release/walferry /walferry

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /walferry /walferry
ENTRYPOINT ["/walferry"]
CMD ["run", "/etc/walferry.toml"]
