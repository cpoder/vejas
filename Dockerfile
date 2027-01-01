# One stage, one binary. No Python anywhere.
# Build and run stages MUST share the same Debian release (glibc), hence the
# explicit -trixie pins on both.
FROM rust:1-slim-trixie AS build
WORKDIR /build
# The runtime and the connector crate it is built on (ADR-0038).
COPY sdk/ sdk/
COPY third_party/ third_party/
COPY core/ core/
RUN cargo build --release --manifest-path core/Cargo.toml

FROM debian:trixie-slim
# openssh-client is for the folders of an SFTP server, which file-poll and file-out
# reach with `ssh` (ADR-0056). There is no `curl`: the runtime's HTTP (webhooks,
# oauth-poll, http-poll) is its own, by ureq and rustls, and the connector crates
# under connectors/ that use curl are not built into this image.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates openssh-client \
    && rm -rf /var/lib/apt/lists/* \
    # ssh runs only for a user that has a name: this one is that of examples/protected
    && useradd --uid 10001 --user-group --no-create-home --home-dir / --shell /usr/sbin/nologin vejas
WORKDIR /app
COPY flows/ flows/
COPY services/ services/
COPY packages/ packages/
COPY connectors/ connectors/
COPY docs/ docs/
COPY --from=build /build/core/target/release/vejas-runtime /usr/local/bin/vejas-runtime
ENV VEJAS_ROOT=/app
# The binary alone stays on loopback. In a container that would reach nothing, and
# publishing the port is the deliberate act: docker-compose.yml keeps it on localhost.
ENV VEJAS_HTTP_ADDR=0.0.0.0:8686
EXPOSE 8686 8787
CMD ["vejas-runtime"]
