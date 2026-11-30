# Multi-stage ultra-lightweight Docker image for TreeSync Go Backend (~18MB final image)
# Frontend UI is built and deployed independently (see frontend/dist).
FROM golang:1.25-alpine AS go-builder
WORKDIR /src/backend
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/treesync ./cmd/treesync

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=go-builder /out/treesync /app/treesync
EXPOSE 8080 18080
ENTRYPOINT ["/app/treesync"]
CMD ["demo", "--port", "8080"]
