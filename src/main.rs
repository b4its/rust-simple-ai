use axum::{
    extract::Json,
    response::sse::{Event, Sse},
    routing::{post, get},
    Router,
};
use futures::stream::{Stream, StreamExt};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde::Deserialize;
use serde_json::json;
use std::{convert::Infallible, time::Duration, env}; // Tambah `env`
use tower_http::cors::CorsLayer;
use dotenvy::dotenv; // Tambah `dotenv`

#[derive(Deserialize)]
struct ChatRequest {
    message: String,
}

#[tokio::main]
async fn main() {
    // 1. Load file .env
    // Ini akan membaca file .env dan memasukkannya ke environment variable proses
    dotenv().ok(); 

    let cors = CorsLayer::permissive();

    let app = Router::new()
        .route("/chat", post(chat_handler))
        .route("/health", get(|| async { "OK" }))
        .layer(cors);

    println!("🚀 Server berjalan di http://localhost:8000");
    
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8000").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn chat_handler(
    Json(payload): Json<ChatRequest>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    
    // 2. Ambil Config dari Environment Variable
    // Menggunakan .expect() agar program memberi tahu jika key lupa diset
    let api_key = env::var("KOLOSAL_API_KEY").expect("KOLOSAL_API_KEY ada di .env");
    let url = env::var("API_URL").unwrap_or_else(|_| "https://api.kolosal.ai/v1/chat/completions".to_string());
    
    let client = reqwest::Client::new();

    let request_body = json!({
        "model": "meta-llama/llama-4-maverick-17b-128e-instruct",
        "messages": [
            { "role": "user", "content": payload.message }
        ],
        "stream": true 
    });

    let req_builder = client
        .post(url)
        .header(CONTENT_TYPE, "application/json")
        .header(AUTHORIZATION, format!("Bearer {}", api_key)) // Gunakan key dari env
        .json(&request_body);

    let stream = async_stream::stream! {
        let response = match req_builder.send().await {
            Ok(resp) => resp,
            Err(e) => {
                yield Ok(Event::default().data(format!("ERR: {}", e)));
                return;
            }
        };

        if !response.status().is_success() {
             let error_text = response.text().await.unwrap_or_default();
             yield Ok(Event::default().data(format!("ERR_API: {}", error_text)));
             return;
        }

        let mut byte_stream = response.bytes_stream();

        while let Some(chunk_result) = byte_stream.next().await {
            match chunk_result {
                Ok(bytes) => {
                    if let Ok(text) = String::from_utf8(bytes.to_vec()) {
                        // Kirim data stream ke frontend
                        yield Ok(Event::default().data(text));
                    }
                }
                Err(e) => {
                    yield Ok(Event::default().data(format!("ERR_STREAM: {}", e)));
                }
            }
        }
    };

    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(Duration::from_secs(10))
            .text("keep-alive-text"),
    )
}