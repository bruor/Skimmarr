# Stage 1: Build binary
FROM golang:1.24-alpine AS builder

WORKDIR /app

# Copy go.mod and download dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy the rest of the source code and assets
COPY . .

# Compile static binary for Linux
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o skimmarr .

# Stage 2: Final minimal runtime image
FROM alpine:3.21
RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app

# Copy binary from builder
COPY --from=builder /app/skimmarr .

# Copy static assets (HTML dashboard)
COPY --from=builder /app/web ./web

# Expose default port
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD wget -qO- "http://127.0.0.1:${PORT#:}/api/version" >/dev/null || exit 1

# Set standard environment variables (can be overridden in docker-compose)
ENV PORT=8080
ENV CACHE_DIR=/var/cache/skimmarr/files
ENV TMP_DIR=/var/cache/skimmarr/tmp

CMD ["./skimmarr"]
