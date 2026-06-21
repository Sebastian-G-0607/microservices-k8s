# --- Etapa de Compilación ---
FROM rust:1.96.0-slim-bookworm AS builder

# Establecer directorio de trabajo para compilar
WORKDIR /usr/src/app

# Instalar herramientas esenciales y dependencias de TLS
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Crear un nuevo proyecto vacío para cachear la compilación de dependencias
RUN cargo new --bin rustapi
WORKDIR /usr/src/app/rustapi

# Copiar archivos de configuración de dependencias
COPY Cargo.toml Cargo.lock ./

# Compilar únicamente las dependencias en modo Release para aprovechar la caché de Docker
RUN cargo build --release
# Eliminar el código dummy autogenerado
RUN rm src/*.rs

# Copiar el código fuente real del proyecto
COPY src ./src

# Volver a compilar, esta vez con el código fuente real de la aplicación
RUN touch src/main.rs && cargo build --release

# --- Etapa de Ejecución de Producción ---
FROM debian:bookworm-slim

# Instalar los certificados CA necesarios para conexiones HTTPS seguras salientes (requerido por reqwest)
RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Crear un usuario no privilegiado (no-root) para mejorar la seguridad del contenedor
RUN useradd -ms /bin/bash appuser
USER appuser

# Establecer el directorio de ejecución seguro
WORKDIR /app

# Copiar el ejecutable compilado en la etapa anterior
COPY --from=builder /usr/src/app/rustapi/target/release/RustApi /app/rust-api

# Exponer el puerto por defecto (configurable en ejecución)
EXPOSE 8080

# Comando por defecto para iniciar la API
CMD ["./rust-api"]
