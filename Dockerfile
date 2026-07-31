FROM gcr.io/distroless/static-debian12:nonroot

ARG APP_VERSION=dev
ARG QLITE_BINARY=qlite-redis-linux-amd64

LABEL org.opencontainers.image.title="QLite Redis" \
      org.opencontainers.image.description="Multi-tenant Redis-compatible service" \
      org.opencontainers.image.source="https://github.com/qlitecloud/qlite-redis" \
      org.opencontainers.image.version="${APP_VERSION}"

COPY --chown=65532:65532 ${QLITE_BINARY} /usr/local/bin/qlite-redis

USER 65532:65532
EXPOSE 16379 16380
STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/qlite-redis"]
