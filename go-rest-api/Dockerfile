# --- Stage 1: Build ---
FROM golang:1.20-alpine AS builder

# Configurar el directorio de trabajo
WORKDIR /app

# Instalar ca-certificates (útil para llamadas HTTPS seguras externas si se requieren)
RUN apk --no-cache add ca-certificates

# Copiar los archivos de definición de dependencias
COPY go.mod go.sum* ./

# Descargar dependencias
RUN go mod download

# Copiar el código fuente completo, incluyendo la carpeta de contratos match-proto
COPY . .

# Compilar un binario estático y optimizado para producción sin CGO
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /go-rest-api .

# --- Stage 2: Final (Producción) ---
FROM alpine:3.19

# Instalar certificados CA
RUN apk --no-cache add ca-certificates

# Crear un usuario no privilegiado para ejecutar el contenedor de forma segura
RUN adduser -D -g '' appuser

WORKDIR /app

# Copiar el binario desde la etapa de construcción
COPY --from=builder /go-rest-api .

# Cambiar al usuario no raíz
USER appuser

# Exponer el puerto por defecto (3000)
EXPOSE 3000

# Ejecutar el binario
CMD ["./go-rest-api"]
