#![allow(unused_imports)]

mod resp;

use resp::{RespHandler, Value};

use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use std::collections::HashMap;
use std::collections::btree_map::Keys;
use std::sync::Arc;
use std::time::{Instant, Duration};

enum EntryValue {
    String(String),
    List(Vec<String>),
}

struct Entry {
    value: EntryValue,
    expires_at: Option<Instant>
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|t| Instant::now() >= t)
    }
}

type Store = Arc<Mutex<HashMap<String, Entry>>>;

#[tokio::main]
async fn main() {
    // Порт берём из переменной окружения PORT, по умолчанию 6379 (как требует Codecrafters).
    // Локально удобно запускать на другом порту, если 6379 занят: `PORT=6380 cargo run`.
    let port = std::env::var("PORT").unwrap_or_else(|_| String::from("6379"));

    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await.unwrap();

    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    loop {
        let stream = listener.accept().await;

        match stream {
            Ok((stream, _)) => {
                println!("Accepted new connection");
                let store = store.clone();
                tokio::spawn(async move {
                    handle_connection(stream, store).await;
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}

async fn handle_connection(stream: TcpStream, store: Store) {
    let mut handler = RespHandler::new(stream);

    loop {
        let value = handler.read_value().await.unwrap();

        let response = match value {
            Value::Array(items) => handle_command(items, store.clone()).await,
            _ => Value::SimpleString("ERR expected array".to_string()),
        };

        handler.write_value(response).await.unwrap();
    }
}

async fn handle_command(arguments: Vec<Value>, store: Store) -> Value {
    let Some(Value::BulkString(cmd)) = arguments.first() else {
        return Value::SimpleString("ERR".to_string());
    };

    if cmd.eq_ignore_ascii_case("ECHO") {
        if let Some(Value::BulkString(arg)) = arguments.get(1) {
            return Value::BulkString(arg.clone());
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("PING") {
        if let Some(Value::BulkString(arg)) = arguments.get(1) {
            return  Value::BulkString(arg.clone());
        }
        return Value::SimpleString("PONG".to_string());
    }

    if cmd.eq_ignore_ascii_case("SET") {
        if let Some(Value::BulkString(key)) = arguments.get(1) && let Some(Value::BulkString(value)) = arguments.get(2) {
            let mut map = store.lock().await;

            let mut expires_at = None;

            if let Some(Value::BulkString(option)) = arguments.get(3) {
                if option.eq_ignore_ascii_case("PX") {
                    let Some(Value::BulkString(millis)) = arguments.get(4) else {
                        return Value::SimpleString("ERR syntax error".to_string());
                    };
                    let Ok(millis) = millis.parse::<u64>() else {
                        return  Value::SimpleString(
                            "Err value is not an integer or out of range".to_string(),
                        );
                    };
                    expires_at = Some(Instant::now() + Duration::from_millis(millis));
                } else {
                    return Value::SimpleString("ERR syntax error".to_string());
                }
            }

            map.insert(key.clone(), Entry { value: EntryValue::String(value.clone()), expires_at: expires_at });
            return  Value::SimpleString("OK".to_string());
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("GET") {
        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let mut map = store.lock().await;

            let expired = match map.get(key) {
                Some(entry) => entry.is_expired(),
                None => false,
            };

            if expired {
                map.remove(key);
                return Value::NullBulkString;
            }

            return match map.get(key) {
                Some(v) => match &v.value {
                    EntryValue::String(s) => Value::BulkString(s.clone()),
                    EntryValue::List(_) => Value::NullBulkString,
                },
                None => Value::NullBulkString
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("RPUSH") {
        let mut elements: Vec<String> = Vec::new();

        for item in arguments.iter().skip(2) {
            match item {
                Value::BulkString(s) => elements.push(s.clone()),
                _ => return Value::SimpleString("ERR wrong number of arguments".to_string()),
            }
        }

        if elements.is_empty() {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        }

        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let mut map = store.lock().await;

            return match map.get_mut(key) {
                Some(entry) => match &mut entry.value {
                    EntryValue::List(list) => {
                        for el in &elements {
                            list.push(el.clone());
                        }
                        Value::Integer(list.len() as i64)
                    },
                    EntryValue::String(_) => Value::SimpleString("WRONG TYPE".to_string()),
                },
                None => {
                    let len = elements.len() as i64;
                    let list = EntryValue::List(elements);
                    map.insert(key.clone(), Entry { value: list, expires_at: None });
                    Value::Integer(len)
                }
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("LPUSH") {
        let mut elements: Vec<String> = Vec::new();

        for item in arguments.iter().skip(2) {
            match item {
                Value::BulkString(s) => elements.push(s.clone()),
                _ => return Value::SimpleString("ERR wrong number of arguments".to_string()),
            }
        }

        if elements.is_empty() {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        }

        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let mut map = store.lock().await;

            return match map.get_mut(key) {
                Some(entry) => match &mut entry.value {
                    EntryValue::List(list) => {
                        for el in &elements {
                            list.insert(0, el.clone());
                        }
                        Value::Integer(list.len() as i64)
                    },
                    EntryValue::String(_) => Value::SimpleString("WRONG TYPE".to_string()),
                },
                None => {
                    let len = elements.len() as i64;
                    elements.reverse();
                    let list = EntryValue::List(elements);
                    map.insert(key.clone(), Entry { value: list, expires_at: None });
                    Value::Integer(len)
                }
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("LRANGE") {
        if let Some(Value::BulkString(key)) = arguments.get(1)
        && let Some(Value::BulkString(start)) = arguments.get(2)
        && let Some(Value::BulkString(end)) = arguments.get(3) {
            let Ok(start) = start.parse::<isize>() else {
                return Value::SimpleString("Err value is not an integer or out of range".to_string())
            };
            let Ok(end) = end.parse::<isize>() else {
                return Value::SimpleString("Err value is not an integer or out of range".to_string())
            };
            let map = store.lock().await;
            let record = map.get(key);

            return match record {
                Some(list) => {
                    match &list.value {
                        EntryValue::List(list) => {
                            let len = list.len() as isize;
                            let mut start = start;
                            let mut end = end;
                            if start < 0 {
                                start += len;
                            }
                            if start < 0 {
                                start = 0;
                            }
                            if end < 0 {
                                end += len;
                            }
                            if start >= list.len() as isize || start > end {
                                return Value::Array(Vec::new());
                            } else {
                                let end = end.min(list.len() as isize - 1);
                                let mut result: Vec<Value> = Vec::new();
                                for el in &list[(start as usize)..=(end as usize)] {
                                    result.push(Value::BulkString(el.clone()));
                                }
                                return Value::Array(result);
                            }
                        },
                        _ => Value::SimpleString("WRONGTYPE".to_string())
                    }
                },
                None => Value::Array(Vec::new()),
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("LLEN") {
        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let map = store.lock().await;

            return match map.get(key) {
                Some(entry) => {
                    match &entry.value {
                        EntryValue::List(list) => Value::Integer(list.len() as i64),
                        _ => Value::SimpleString("WRONGTYPE".to_string()),
                    }
                },
                None => Value::Integer(0)
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("LPOP") {
        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let mut map = store.lock().await;

            let count: Option<usize> = match arguments.get(2) {
                Some(Value::BulkString(s)) => {
                    let Ok(n) = s.parse::<isize>() else {
                        return Value::SimpleString("ERR value is out of range, must be positive".to_string());
                    };
                    if n < 0 {
                        return Value::SimpleString("ERR value is out of range, must be positive".to_string());
                    }
                    Some(n as usize)
                },
                Some(_) => return Value::SimpleString("ERR value is not an integer or out of range".to_string()),
                None => None,
            };

            return match map.get_mut(key) {
                Some(entry) => {
                    match &mut entry.value {
                        EntryValue::List(list) => {
                            return match count {
                                Some(n) => {
                                    let take = n.min(list.len());
                                    let removed: Vec<Value> = list
                                        .drain(0..take)
                                        .map(Value::BulkString)
                                        .collect();
                                    Value::Array(removed)
                                },
                                None => {
                                    if list.len() == 0 {
                                        return Value::NullBulkString;
                                    }
                                    let first_el = list.remove(0);
                                    return Value::BulkString(first_el);
                                }
                            };
                        },
                        _ => Value::SimpleString("WRONGTYPE".to_string()),
                    }
                },
                None => {
                    if count.is_some() {
                        return Value::NullArray;
                    }
                    return Value::NullBulkString;
                }
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    Value::SimpleString("Err unknown command".to_string())
}

#[cfg(test)]
mod tests;
