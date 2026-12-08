FROM public.ecr.aws/docker/library/rust:1.88.0-bookworm@sha256:af306cfa71d987911a781c37b59d7d67d934f49684058f96cf72079c3626bfe0 AS build

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release --bin casper

FROM public.ecr.aws/docker/library/debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

# Debian Bookworm's PAM security floor for CVE-2025-6020.
# The libzstd1 floor addresses CVE-2026-124851.
# The zlib1g floor addresses CVE-2026-85091.
RUN set -- libpam0g libpam-modules libpam-modules-bin libpam-runtime \
    && apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl libssl3 libzstd1 zlib1g "$@" \
    && for package in "$@"; do \
        version="$(dpkg-query -W -f='${Version}' "$package")" \
            && dpkg --compare-versions "$version" ge '1.5.2-6+deb12u3' \
            || exit 1; \
    done \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libzstd1)" ge '1.5.4+dfsg2-5+deb12u1' \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' zlib1g)" ge '1:1.2.13.dfsg-1+deb12u1' \
    && rm -rf /var/lib/apt/lists/* \
    && addgroup --system casper \
    && adduser --system --ingroup casper --home /data casper \
    && install -d -o casper -g casper /data /data/inputs

COPY --from=build /build/target/release/casper /usr/local/bin/casper

USER casper
WORKDIR /data
ENV ENVIRONMENT=production \
    CASPER_STATE=/data \
    CASPER_INPUTS=/data/inputs \
    CASPER_HOST=0.0.0.0 \
    CASPER_PORT=8090
EXPOSE 8090
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["curl", "--fail", "--silent", "http://127.0.0.1:8090/health"]
CMD ["casper", "http"]
