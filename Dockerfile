# A static binary on distroless/static: no shell, no package manager, runs as
# nonroot (65532). Built natively per architecture (see the workflow).
FROM docker.io/library/rust:1.100.1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# glibc linked statically: the binary never resolves names, which is the part
# of glibc that needs shared libraries at run time.
RUN RUSTFLAGS="-C target-feature=+crt-static" \
    cargo build --release --locked --target "$(uname -m)-unknown-linux-gnu" \
 && cp "target/$(uname -m)-unknown-linux-gnu/release/urlchat" /urlchat

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /urlchat /urlchat
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/urlchat"]
