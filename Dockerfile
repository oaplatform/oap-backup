# Backs up annotated Kubernetes pods to FTP or S3.
#   docker build --build-arg VERSION=<tag> -t oap-backup:<tag> .
# The build runs cargo fmt, clippy and the tests (cargo nextest), with the release build alongside them, and reports to
# TeamCity with service messages (ci/build.sh). The binary runs on every x86-64 CPU; --build-arg TARGET_CPU=x86-64-v3
# builds for Haswell and newer.
# For arm64, which is slow on an x86-64 machine because everything is emulated:
#   docker buildx build --platform linux/arm64 -t oap-backup:<tag>-arm64 .
# The build stage and the runtime image are the same Debian release (trixie), so the binary finds the glibc it was
# linked against.
FROM rust:1.100.1-slim-trixie@sha256:391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578 AS tools-amd64
ADD --checksum=sha256:d039b43c3e0958441b6ad0a39c8884d018b3d2e8fb9928f209074b1100b5e17a \
    https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-0.9.152/cargo-nextest-0.9.152-x86_64-unknown-linux-gnu.tar.gz \
    /tmp/nextest.tar.gz

FROM rust:1.100.1-slim-trixie@sha256:391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578 AS tools-arm64
ADD --checksum=sha256:ca1f81a5b86533eb45ab97e0064aa88e925e53aab9a698ca6331a7cad1f85f07 \
    https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-0.9.152/cargo-nextest-0.9.152-aarch64-unknown-linux-gnu.tar.gz \
    /tmp/nextest.tar.gz

ARG TARGETARCH
FROM tools-${TARGETARCH} AS build
RUN rustup component add rustfmt clippy \
    && tar -xzf /tmp/nextest.tar.gz -C /usr/local/cargo/bin \
    && rm /tmp/nextest.tar.gz

WORKDIR /src
# The dependencies, in their own layer: it is rebuilt only when Cargo.toml or Cargo.lock change.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && touch src/lib.rs src/main.rs && cargo fetch --locked && rm -r src

COPY src ./src
COPY tests ./tests
COPY ci ./ci
# Declared here, so a new VERSION (every TeamCity build) runs and reports the checks again rather than reusing the
# cached layer.
ARG TARGETARCH
ARG VERSION=dev
ARG TARGET_CPU=x86-64
RUN --mount=type=cache,id=oap-backup-target-${TARGETARCH},target=/src/target,sharing=locked \
    VERSION="$VERSION" TARGET_CPU="$TARGET_CPU" sh ci/build.sh /oap-backup

FROM debian:trixie-slim
# CA certificates are needed for HTTPS (S3) and FTPS (--ftp_tls). Time zone
# data is embedded in the binary, so tzdata is not installed.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /oap-backup /oap-backup

# oap-backup needs no root: it only talks to the Kubernetes API and the
# backup storage, and writes no files. The image also runs in the backup pods,
# which use its sh, mkfifo and chmod.
USER 65532:65532
EXPOSE 9090

ENTRYPOINT ["/oap-backup"]
