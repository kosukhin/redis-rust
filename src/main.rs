#![allow(unused_imports)]

mod resp;

use resp::{RespHandler, Value};

use tokio::net::{TcpListener, TcpStream};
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
                    handle_connection(stream).await;
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

async fn handle_connection(mut stream: TcpStream) {
    let mut handler = RespHandler::new(stream);

    loop {
        let value = handler.read_value().await.unwrap();

        let response = match value {
            Value::Array(items) => handle_command(items),
            _ => Value::SimpleString("ERR expected array".to_string()),
        };

        handler.write_value(response).await.unwrap();
    }
}

fn handle_command(items: Vec<Value>) -> Value {
    let Some(Value::BulkString(cmd)) = items.first() else {
        return Value::SimpleString("ERR".to_string());
    };

    if cmd.eq_ignore_ascii_case("ECHO") {
        if let Some(Value::BulkString(arg)) = items.get(1) {
            return Value::BulkString(arg.clone());
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("PING") {
        if let Some(Value::BulkString(arg)) = items.get(1) {
            return  Value::BulkString(arg.clone());
        }
        return Value::SimpleString("PONG".to_string());
    }

    Value::SimpleString("Err unknown command".to_string())
}
