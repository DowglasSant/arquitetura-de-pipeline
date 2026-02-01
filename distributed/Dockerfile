# ═══════════════════════════════════════════════════════════════════════════════
#  Multi-stage Dockerfile for Pipeline Services
# ═══════════════════════════════════════════════════════════════════════════════

# Build stage
FROM golang:1.22-alpine AS builder

ARG SERVICE

WORKDIR /app

# Copia go.mod e go.sum primeiro para cache de dependências
COPY go.mod go.sum ./
RUN go mod download

# Copia o código fonte
COPY . .

# Compila o serviço específico
RUN CGO_ENABLED=0 GOOS=linux go build -o /service ./distributed/${SERVICE}

# Runtime stage
FROM alpine:3.19

ARG SERVICE

# Instala certificados CA para chamadas HTTPS
RUN apk --no-cache add ca-certificates

WORKDIR /app

# Copia o binário compilado
COPY --from=builder /service /app/service

# Define o ponto de entrada
ENTRYPOINT ["/app/service"]
