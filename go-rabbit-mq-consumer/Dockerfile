# --- Stage 1: Build ---
FROM golang:alpine AS builder

# Configurar el directorio de trabajo
WORKDIR /app

# Instalar ca-certificates y tzdata
RUN apk --no-cache add ca-certificates tzdata

# Copiar los archivos de definición de dependencias
COPY go.mod go.sum* ./

# Descargar dependencias
RUN go mod download

# Copiar el código fuente completo
COPY . .

# Compilar un binario estático y optimizado para producción sin CGO
# Las banderas -w -s eliminan la información de depuración y los símbolos para reducir el tamaño del binario
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /go-rabbit-mq-consumer .

# --- Stage 2: Final (Producción) ---
FROM alpine:3.19

# Instalar certificados CA y tzdata
RUN apk --no-cache add ca-certificates tzdata

# Crear un usuario no privilegiado para ejecutar el contenedor de forma segura
RUN adduser -D -g '' appuser

WORKDIR /app

# Copiar el binario desde la etapa de construcción
COPY --from=builder /go-rabbit-mq-consumer .

# Cambiar al usuario no raíz
USER appuser

# Ejecutar el binario
CMD ["./go-rabbit-mq-consumer"]
