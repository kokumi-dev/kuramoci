FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.10.0@sha256:40fe21f44bb8cddf1eb1226db190d0a984118f62ee02a91b77d99448d28264a6 AS xx

FROM --platform=$BUILDPLATFORM rust:1.100.0-alpine3.24@sha256:8d0e82abfdf9a38071e07cabc5afba4ddbe077631a80e4e742a760c38beadc33 AS build
COPY --from=xx / /
RUN apk add --no-cache clang lld
WORKDIR /src

COPY rust-toolchain.toml ./
RUN rustup toolchain install --no-self-update
ARG TARGETPLATFORM
RUN rustup target add "$(xx-cargo --print-target-triple)"

# rustc links aarch64-unknown-linux-musl with -static -no-pie, and clang warns
# that it does not use -no-pie there.
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_RUSTFLAGS="-C link-arg=-Wno-unused-command-line-argument"

COPY Cargo.toml Cargo.lock ./
COPY src src
RUN xx-cargo build --locked --release && \
    bin="target/$(xx-cargo --print-target-triple)/release/kuramoci" && \
    xx-verify --static "$bin" && \
    cp "$bin" /kuramoci

FROM scratch
COPY --from=build /kuramoci /kuramoci

USER 65532:65532
EXPOSE 5000
ENTRYPOINT ["/kuramoci"]
# 127.0.0.1 inside the container cannot be reached from outside it.
CMD ["--listen", "0.0.0.0:5000"]
