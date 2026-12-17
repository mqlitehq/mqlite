# mqlite broker — single static pure-Go binary (no CGO, minimal scratch runtime).
# Build:  docker build --platform linux/amd64 -t mqlite:dev .
# Run:    docker run --platform linux/amd64 -p 6754:6754 -e MQLITE_TOKENS=mqk_dev mqlite:dev

# Use a supported Go builder image on $BUILDPLATFORM (no QEMU) to cross-compile
# the static pure-Go binary and stage only the minimal arch-independent runtime
# data files (TLS CA bundle, IANA tzdata, licenses, /data, and /tmp). Scan the
# actual output binary during every build; a source scan under CI's different
# toolchain cannot validate this artifact.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine3.24 AS build
ARG TARGETARCH
WORKDIR /src
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates tzdata \
 && mkdir -p /out/data /out/tmp && chmod 1777 /out/tmp
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# CGO_ENABLED=0 -> fully static binary (modernc sqlite + libsql are pure Go).
# Keep symbols for binary vulnerability analysis; remove only DWARF debug data.
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH:-amd64} go build -trimpath -ldflags "-w" -o /out/mqlite ./cmd/mqlite
RUN go run golang.org/x/vuln/cmd/govulncheck@latest -mode=binary /out/mqlite

FROM scratch AS runtime
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/mqlitehq/mqlite" \
      org.opencontainers.image.version=$VERSION \
      org.opencontainers.image.revision=$REVISION
# Zero OS userland, shell, or package manager: copy only the static binary,
# CA certificates (TLS to remote Turso/libSQL), IANA tzdata (TZ / expr date),
# licenses, and writable /data + /tmp directories.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo /usr/share/zoneinfo
COPY --from=build /out/data /data
COPY --from=build /out/tmp /tmp
COPY --from=build /out/mqlite /usr/local/bin/mqlite
COPY --from=build /src/LICENSE /usr/share/licenses/mqlite/LICENSE
COPY --from=build /src/internal/libsqlcompat/LICENSE /usr/share/licenses/mqlite/libsql-client-go/LICENSE
COPY --from=build /src/internal/libsqlcompat/NOTICE /usr/share/licenses/mqlite/libsql-client-go/NOTICE
EXPOSE 6754
ENV PATH=/usr/local/bin
# Default to a local file DB on the /data volume. Override MQLITE_DB with a
# libsql://... URL (+ MQLITE_DB_AUTH_TOKEN) to use remote Turso instead.
ENV MQLITE_DB=file:/data/mq.db
VOLUME ["/data"]
ENTRYPOINT ["mqlite"]
# No --addr: use the built-in default :6754 (MQLITE_ADDR can still override it).
CMD ["serve"]
