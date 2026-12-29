use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::broadcast;

async fn ws_handler(ws: WebSocketUpgrade, State(tx): State<broadcast::Sender<String>>) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, tx))
}

async fn handle_socket(socket: WebSocket, tx: broadcast::Sender<String>) {
    println!("--- Android client connected! Type below to send a message: ---");
    let (mut sender, mut receiver) = socket.split();
    let mut rx = tx.subscribe();

    // Task 1: send messages typed in Rust terminal -> Android
    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if sender.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    // Task 2: print messages received from Android -> Rust terminal
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            if let Message::Text(text) = msg {
                println!("Android: {text}");
            }
        }
    });

    tokio::select! {
        _ = &mut send_task => recv_task.abort(),
        _ = &mut recv_task => send_task.abort(),
    }

    println!("--- Android client disconnected ---");
}

#[tokio::main]
async fn main() {
    let (tx, _) = broadcast::channel::<String>(100);

    // Background task: read lines you type in RustRover's terminal and send to Android
    let tx_terminal = tx.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if !line.trim().is_empty() {
                let _ = tx_terminal.send(line);
            }
        }
    });

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .with_state(tx);

    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".to_string());
    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .unwrap();

    println!("Server running! Waiting for Android on ws://0.0.0.0:8080/ws");
    axum::serve(listener, app).await.unwrap();
}