# Dockerfile for SNMP Trap Listener
# 
# Build stages:
#   builder - compiles the Go application
#   snmptrap - final runtime image
#
# Usage:
#   docker build -f snmp-trap/Dockerfile --target snmptrap -t snmp-trap-listener .
#   docker run --rm -p 1620:162/udp snmp-trap-listener

FROM golang:1.25-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git gcc musl-dev

# Set working directory
WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the trap listener service
RUN CGO_ENABLED=1 GOOS=linux go build \
    -a -installsuffix cgo \
    -ldflags="-w -s" \
    -o /build/snmptrap \
    ./cmd/snmptrap

# Final runtime image
FROM alpine:latest

# Install runtime dependencies
RUN apk add --no-cache ca-certificates curl

# Create non-root user
RUN addgroup -g 1000 snmp && \
    adduser -D -u 1000 -G snmp snmp

# Copy compiled binary from builder
COPY --from=builder /build/snmptrap /usr/local/bin/snmptrap

# Set user
USER snmp

# Default health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:9081/health || exit 1

# Expose ports
# 162/UDP - SNMP trap port
# 9081 - Health check and metrics
EXPOSE 162/udp 9081

# Run the trap listener
ENTRYPOINT ["/usr/local/bin/snmptrap"]

# Default command-line flags
# Dùng stdout mode để test (không cần Kafka)
# Để dùng Kafka: override CMD với -kafka.brokers kafka:9092 -kafka.topic snmp-traps
CMD ["-listen.ip", "0.0.0.0", "-listen.port", "162", "-output.stdout", "-log.level", "info"]
