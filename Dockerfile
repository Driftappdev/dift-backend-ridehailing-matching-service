# ==============================
# Build Stage
# ==============================
FROM golang:1.21-alpine AS builder

WORKDIR /app

# Install git for fetching dependencies
RUN apk add --no-cache git

# Copy go.mod and go.sum first for caching dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy the rest of the source code
COPY . .

# Build the binary
RUN go build -o matching-service ./cmd/main.go

# ==============================
# Final Stage
# ==============================
FROM alpine:latest

WORKDIR /app

# Copy binary from builder
COPY --from=builder /app/matching-service .

# Copy config folder
COPY ./config ./config

# Set environment variables if needed
ENV CONFIG_PATH=/app/config/appconfig/config.yaml

# Expose gRPC port
EXPOSE 50053

# Command to run
CMD ["./matching-service"]
