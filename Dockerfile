FROM golang:1.24-alpine

WORKDIR /app

# Install git and other dependencies
RUN apk add --no-cache git netcat-openbsd

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Expose port for API
EXPOSE 8080

CMD ["go", "run", "cmd/producer/main.go"]