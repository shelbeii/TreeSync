# Multi-stage ultra-lightweight Docker image for TreeSync Go Backend (~18MB final image)
# Frontend UI is built and deployed independently (see frontend/dist).
FROM golang:1.27.5-alpine AS go-builder
WORKDIR /src/backend
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/treesync ./cmd/treesync

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata wget \
 && addgroup -S treesync && adduser -S -G treesync treesync
WORKDIR /app
COPY --from=go-builder --chmod=0555 /out/treesync /app/treesync
USER treesync
EXPOSE 27320 27310 8080 18080
HEALTHCHECK --interval=30s --timeout=6s --start-period=10s --retries=3 \
  CMD sh -c 'h="${TREESYNC_HEALTH_HOST:-127.0.0.1}"; for p in ${TREESYNC_HEALTH_PORT:-27320 27310 8080 18080}; do wget -T 1 -qO- "http://${h}:${p}/healthz" >/dev/null 2>&1 || wget -T 1 -qO- --no-check-certificate "https://${h}:${p}/healthz" >/dev/null 2>&1 && exit 0; done; exit 1'
ENTRYPOINT ["/app/treesync"]
CMD ["serve", "--config", "/etc/treesync/node.yaml"]
