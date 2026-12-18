#![allow(unused_imports)]
use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() {
    // Порт берём из переменной окружения PORT, по умолчанию 6379 (как требует Codecrafters).
    // Локально удобно запускать на другом порту, если 6379 занят: `PORT=6380 cargo run`.
    let port = std::env::var("PORT").unwrap_or_else(|_| String::from("6379"));

    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await.unwrap();

    loop {
        let stream = listener.accept().await;

        match stream {
            Ok((mut stream, _)) => {
                println!("Accepted new connection");
                tokio::spawn(async move {
                    let mut buf = [0; 512];
                    loop {
                        let bytes_read = stream.read(&mut buf).await.unwrap();
                        if bytes_read == 0 {
                            break;
                        }
                        stream.write(b"+PONG\r\n").await.unwrap();
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
