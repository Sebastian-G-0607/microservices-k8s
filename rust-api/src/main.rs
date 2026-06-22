use axum::{
    routing::post,
    Json, Router,
    http::StatusCode,
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
use std::env;
use std::net::SocketAddr;
use reqwest::{Client, Url};

#[derive(Debug, Serialize, Deserialize, Clone)]
struct MatchData {
    home_team: String,
    away_team: String,
    home_goals: u32,
    away_goals: u32,
    username: String,
    timestamp: String,
}

#[tokio::main]
async fn main() {
    // Cargar variables de entorno desde el archivo .env si existe
    dotenvy::dotenv().ok();

    // Requerir obligatoriamente el puerto para producción
    let port_str = env::var("PORT")
        .expect("ERROR DE CONFIGURACIÓN: La variable de entorno 'PORT' es requerida y debe estar definida.");
    let port = port_str
        .parse::<u16>()
        .expect("ERROR DE CONFIGURACIÓN: La variable 'PORT' debe ser un número entero de puerto válido (0-65535).");

    // Requerir obligatoriamente la URL del servicio de destino para producción
    let mut destination_url_str = env::var("DESTINATION_URL")
        .expect("ERROR DE CONFIGURACIÓN: La variable de entorno 'DESTINATION_URL' es requerida y debe estar definida.");

    // Asegurarse de que la URL termine en /match para redirigir correctamente
    if !destination_url_str.ends_with("/match") {
        if destination_url_str.ends_with('/') {
            destination_url_str.push_str("match");
        } else {
            destination_url_str.push_str("/match");
        }
    }

    // Validar en el arranque que la URL proporcionada sea válida
    let destination_url = Url::parse(&destination_url_str)
        .expect("ERROR DE CONFIGURACIÓN: La variable 'DESTINATION_URL' no contiene una URL válida.");

    println!("Iniciando Rust API en el puerto {}...", port);
    println!("Las peticiones se redirigirán a: {}", destination_url);

    // Compartir el cliente HTTP y la URL de destino mediante el estado de Axum
    let app_state = AppState {
        client: Client::new(),
        destination_url,
    };

    // Construir la aplicación con las rutas
    let app = Router::new()
        .route("/match", post(handle_match))
        .with_state(app_state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    
    axum::serve(listener, app).await.unwrap();
}

#[derive(Clone)]
struct AppState {
    client: Client,
    destination_url: Url,
}

async fn handle_match(
    axum::extract::State(state): axum::extract::State<AppState>,
    Json(payload): Json<MatchData>,
) -> impl IntoResponse {
    match serde_json::to_string_pretty(&payload) {
        Ok(pretty) => println!("Recibido JSON:\n{}", pretty),
        Err(_) => println!("Recibido JSON (raw): {:?}", payload),
    }

    // Reenviar a la otra API externa
    match state.client
        .post(state.destination_url.clone())
        .json(&payload)
        .send()
        .await
    {
        Ok(res) => {
            let status = res.status();
            println!("Reenvío exitoso. Código de respuesta: {}", status);
            if status.is_success() {
                (StatusCode::OK, "Datos recibidos y reenviados exitosamente".to_string())
            } else {
                (
                    StatusCode::BAD_GATEWAY,
                    format!("El servicio de destino respondió con error: {}", status),
                )
            }
        }
        Err(e) => {
            eprintln!("Error al reenviar datos a la otra API: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Error al conectar con el servicio de destino: {}", e),
            )
        }
    }
}
