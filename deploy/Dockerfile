# Multi-stage ultra-lightweight Docker image for TreeSync Go Backend (~18MB final image)
# Frontend UI is built and deployed independently (see frontend/dist).
FROM golang:1.27.4-alpine AS go-builder
WORKDIR /src/backend
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/treesync ./cmd/treesync

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata wget \
 && addgroup -S treesync && adduser -S -G treesync treesync
WORKDIR /app
COPY --from=go-builder /out/treesync /app/treesync
RUN chown -R treesync:treesync /app
USER treesync
EXPOSE 27320 27310 8080 18080
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
  CMD sh -c 'for p in ${TREESYNC_HEALTH_PORT:-27320 27310 8080 18080}; do wget -qO- "http://127.0.0.1:${p}/healthz" >/dev/null 2>&1 || wget -qO- --no-check-certificate "https://127.0.0.1:${p}/healthz" >/dev/null 2>&1 && exit 0; done; exit 1'
ENTRYPOINT ["/app/treesync"]
CMD ["serve", "--config", "/etc/treesync/node.yaml"]
