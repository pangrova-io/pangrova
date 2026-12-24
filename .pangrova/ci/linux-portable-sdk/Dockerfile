# syntax=docker/dockerfile:1
# Qualification-only Noble userspace. Never substitute for the Jammy production builder.
ARG BASE_IMAGE=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
FROM ${BASE_IMAGE}
ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC LC_ALL=C.UTF-8
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc-13 g++-13 build-essential binutils cmake ninja-build autoconf automake libtool pkg-config \
    curl ca-certificates wget git python3 python3-pip openjdk-17-jdk-headless \
    libgflags-dev libopenblas-dev libomp-dev libssl-dev libcurl4-openssl-dev \
    libunwind-dev libc-ares-dev libicu-dev libdouble-conversion-dev libgoogle-glog-dev \
    libbz2-dev libgtest-dev libgmock-dev libevent-dev liblz4-dev libzstd-dev libre2-dev \
    libsnappy-dev libsodium-dev libelf-dev libdwarf-dev bison flex libfl-dev tzdata libxxhash-dev \
    zlib1g-dev xz-utils unzip zip patch patchelf ccache lld zstd checkinstall \
    && rm -rf /var/lib/apt/lists/*
ARG RUSTUP_VERSION=1.28.2
ARG RUST_TOOLCHAIN=1.98.1
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo
ENV PATH=/opt/cargo/bin:$PATH RUSTUP_TOOLCHAIN=1.98.1 RUSTUP_AUTO_INSTALL=0
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-gnu ;; arm64) target=aarch64-unknown-linux-gnu ;; *) exit 1 ;; \
    esac; \
    url="https://static.rust-lang.org/rustup/archive/$RUSTUP_VERSION/$target/rustup-init"; \
    cd /tmp; curl --proto '=https' --tlsv1.2 -fsSL --retry 4 "$url" -o rustup-init; \
    curl --proto '=https' --tlsv1.2 -fsSL --retry 4 "$url.sha256" -o rustup-init.sha256; \
    sha256sum -c rustup-init.sha256; chmod +x rustup-init; \
    ./rustup-init -y --profile minimal --default-toolchain none; \
    rustup toolchain install "$RUST_TOOLCHAIN" --profile minimal --no-self-update; \
    rustc --version; chmod -R a+rX /opt/rustup /opt/cargo; \
    rm -f rustup-init rustup-init.sha256
WORKDIR /probe
