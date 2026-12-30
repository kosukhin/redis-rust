#![allow(unused_imports)]

mod resp;

use resp::{RespHandler, Value};

use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, oneshot};
use std::collections::{HashMap, VecDeque};
use std::collections::btree_map::Keys;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH, Instant, Duration};

enum EntryValue {
    String(String),
    List(Vec<String>),
    Stream(Vec<StreamEntry>),
}

// === Стрим у меня это вектор с полями + id ===
struct StreamEntry {
    id: String,
    fields: Vec<(String, String)>,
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

struct Shared {
    map: HashMap<String, Entry>,
    waiters: HashMap<String, VecDeque<oneshot::Sender<String>>>,
}

type Store = Arc<Mutex<Shared>>;

fn delivery_to_waiters(
    waiters: &mut HashMap<String, VecDeque<oneshot::Sender<String>>>,
    key: &str,
    list: &mut Vec<String>
) {
    while !list.is_empty() {
        let Some(queue) = waiters.get_mut(key) else {
            break;
        };
        let Some(tx) = queue.pop_front() else {
            break;
        };
        if tx.send(list[0].clone()).is_ok() {
            list.remove(0);
        }
    }

    if waiters.get(key).is_some_and(|queue| queue.is_empty()) {
        waiters.remove(key);
    }
}

#[tokio::main]
async fn main() {
    // Порт берём из переменной окружения PORT, по умолчанию 6379 (как требует Codecrafters).
    // Локально удобно запускать на другом порту, если 6379 занят: `PORT=6380 cargo run`.
    let port = std::env::var("PORT").unwrap_or_else(|_| String::from("6379"));

    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await.unwrap();

    let store: Store = Arc::new(Mutex::new(Shared {
        map: HashMap::new(),
        waiters: HashMap::new()
    }));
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
            let mut shared = store.lock().await;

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

            shared.map.insert(key.clone(), Entry { value: EntryValue::String(value.clone()), expires_at: expires_at });
            return  Value::SimpleString("OK".to_string());
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("GET") {
        if let Some(Value::BulkString(key)) = arguments.get(1) {
            let mut shared = store.lock().await;

            let expired = match shared.map.get(key) {
                Some(entry) => entry.is_expired(),
                None => false,
            };

            if expired {
                shared.map.remove(key);
                return Value::NullBulkString;
            }

            return match shared.map.get(key) {
                Some(v) => match &v.value {
                    EntryValue::String(s) => Value::BulkString(s.clone()),
                    EntryValue::List(_) | EntryValue::Stream(_) => Value::NullBulkString,
                },
                None => Value::NullBulkString
            };
        }
        return Value::SimpleString("ERR wrong number of arguments".to_string());
    }

    if cmd.eq_ignore_ascii_case("RPUSH") {
        return push_command(&arguments, store, false).await;
    }

    if cmd.eq_ignore_ascii_case("LPUSH") {
        return push_command(&arguments, store, true).await;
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
            let shared = store.lock().await;
            let record = shared.map.get(key);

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
            let shared = store.lock().await;

            return match shared.map.get(key) {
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
            let mut shared = store.lock().await;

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

            return match shared.map.get_mut(key) {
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

    if cmd.eq_ignore_ascii_case("BLPOP") {
        let Some(Value::BulkString(key)) = arguments.get(1) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let Some(Value::BulkString(timeout_raw)) = arguments.get(2) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let Ok(timeout_secs) = timeout_raw.parse::<f64>() else {
            return Value::SimpleString("ERR timeout is not a float or out of range".to_string());
        };
        if timeout_secs < 0.0 {
            return Value::SimpleString("ERR timeout negative".to_string());
        }
        let mut shared = store.lock().await;
        if let Some(entry) = shared.map.get_mut(key) {
            match &mut entry.value {
                EntryValue::List(list) => {
                    if !list.is_empty() {
                        let el = list.remove(0);
                        return Value::Array(vec![
                            Value::BulkString(key.clone()),
                            Value::BulkString(el)
                        ]);
                    }
                },
                EntryValue::String(_) | EntryValue::Stream(_) => {
                    return Value::SimpleString("WRONGTYPE".to_string());
                }
            }
        }

        let (tx, rx) = oneshot::channel::<String>();

        shared
            .waiters
            .entry(key.clone())
            .or_default()
            .push_back(tx);

        drop(shared);

        let popped = if timeout_secs == 0.0 {
            rx.await.ok()
        } else {
            match tokio::time::timeout(
                Duration::from_secs_f64(timeout_secs),
                rx
            ).await {
                Ok(Ok(item)) => Some(item),
                _ => None
            }
        };

        return match popped {
            Some(el) => Value::Array(vec![
                Value::BulkString(key.clone()),
                Value::BulkString(el),
            ]),
            None => Value::NullArray
        };

    }

    if cmd.eq_ignore_ascii_case("XADD") {
        let Some(Value::BulkString(key)) = arguments.get(1) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let Some(Value::BulkString(id)) = arguments.get(2) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };

        if arguments.len() < 5 || (arguments.len() - 3) % 2 != 0 {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        }

        let mut fields: Vec<(String, String)> = Vec::new();
        let mut i = 3;
        while i + 1 < arguments.len() {
            let (Value::BulkString(field), Value::BulkString(value)) = (&arguments[i], &arguments[i+1])
            else {
                return Value::SimpleString("ERR wrong number of arguments".to_string());
            };
            fields.push((field.clone(), value.clone()));
            i += 2;
        }

        let mut shared = store.lock().await;

        if let Some(entry) = shared.map.get(key)
            && !matches!(&entry.value, EntryValue::Stream(_))
            {
                return Value::SimpleString("WRONGTYPE".to_string());
            }

        let entry = shared.map.entry(key.clone()).or_insert_with(|| Entry {
            value: EntryValue::Stream(Vec::new()),
            expires_at: None
        });

        let EntryValue::Stream(stream) = &mut entry.value else {
            return Value::SimpleString("WRONGTYPE".to_string());
        };

        let Some((ms, seq)) = resolve_id(id, stream) else {
            return Value::SimpleError(
                "ERR ivalid stream id specified as stream command argument".to_string()
            );
        };

        if ms == 0 && seq == 0 {
            return Value::SimpleError(
                "ERR The ID specified in XADD must be greater than 0-0".to_string()
            );
        }

        if let Some(last) = stream.last() {
            let (last_ms, last_seq) = parse_entry_id(&last.id).unwrap();
            if (ms, seq) <= (last_ms, last_seq) {
                return Value::SimpleError(
                    "ERR The ID specified in XADD is equal or smaller than the target stream top item".to_string()
                );
            }
        }

        let resolved_id = format!("{}-{}", ms, seq);

        stream.push(StreamEntry { id: resolved_id.clone(), fields });

        return Value::BulkString(resolved_id);
    }

    if cmd.eq_ignore_ascii_case("XRANGE") {
        // === Получаем входные аргументы именованно ===
        let Some(Value::BulkString(key)) = arguments.get(1) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let Some(Value::BulkString(start_raw)) = arguments.get(2) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let Some(Value::BulkString(end_raw)) = arguments.get(3) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };

        // === Парсим диапазон в корректном числовом типе ===
        let (Some(start), Some(end)) = (
            parse_range_bound(start_raw, false),
            parse_range_bound(end_raw, true)
        ) else {
            return Value::SimpleString(
                "ERR Invalid stream ID specified as stream command argument".to_string()
            );
        };

        // === Получаем блокировку на стор ===
        let shared = store.lock().await;

        // === Из стора получаем значение по ключу ===
        let Some(entry) = shared.map.get(key) else {
            return Value::Array(Vec::new());
        };

        // === Убеждаемся что значение по ключу это стрим иначе ошибка ===
        let EntryValue::Stream(stream) = &entry.value else {
            return Value::SimpleError(
                "WRONGTYPE Operation against a key holding the wrong kind of value".to_string()
            )
        };

        // === Фильтруем найденный стрим чтобы записи были в нужном диапазоне ===
        let matched: Vec<&StreamEntry> = stream
            .iter()
            .filter(|e| {
                let (ms, seq) = parse_entry_id(&e.id).unwrap();
                // Лексикографиеское сравнение
                (ms, seq) >= start && (ms, seq) <= end
            })
            .collect();

        // === Форматируем ответ [id, [field value...]] ===
        let result: Vec<Value> = matched
            .into_iter()
            .map(|e| {
                let fields: Vec<Value> = e
                    .fields
                    .iter()
                    .flat_map(|(f, v)| [Value::BulkString(f.clone()), Value::BulkString(v.clone())])
                    .collect();
                Value::Array(vec![Value::BulkString(e.id.clone()), Value::Array(fields)])
            })
            .collect();

        return Value::Array(result);
    }

    if cmd.eq_ignore_ascii_case("TYPE") {
        let Some(Value::BulkString(key)) = arguments.get(1) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        let mut shared = store.lock().await;
        let expired = match shared.map.get(key) {
            Some(entry) => entry.is_expired(),
            None => false,
        };
        if expired {
            shared.map.remove(key);
            return Value::SimpleString("none".to_string());
        }
        return match shared.map.get(key) {
            Some(entry) => match &entry.value {
                EntryValue::List(_) => Value::SimpleString("list".to_string()),
                EntryValue::String(_) => Value::SimpleString("string".to_string()),
                EntryValue::Stream(_) => Value::SimpleString("stream".to_string()),
            },
            None => Value::SimpleString("none".to_string()),
        }
    }
    
    if cmd.eq_ignore_ascii_case("XREAD") {
        let (Some(Value::BulkString(streams_kw)), Some(Value::BulkString(key)), Some(Value::BulkString(id_raw))) = (arguments.get(1), arguments.get(2), arguments.get(3)) else {
            return Value::SimpleString("ERR wrong number of arguments".to_string());
        };
        if !streams_kw.eq_ignore_ascii_case("STREAMS") {
            return Value::SimpleString("ERR syntax error".to_string());
        }
        let Some(start) = parse_entry_id(id_raw) else {
            return Value::SimpleString("ERR Invalid stream ID specified as stream command argument".to_string());
        };
        let shared = store.lock().await;
        let Some(entry) = shared.map.get(key) else {
            return Value::NullArray;
        };
        let EntryValue::Stream(stream) = &entry.value else {
            return Value::SimpleError("WRONGTYPE Operation against a key holding the wrong kind of value".to_string());
        };
        let matched: Vec<&StreamEntry> = stream
            .iter()
            .filter(|e| {
                let (ms, seq) = parse_entry_id(&e.id).unwrap();
                (ms, seq) > start
            })
            .collect();
        if matched.is_empty() { return Value::NullArray; }
        let entries: Vec<Value> = matched.into_iter().map(|e| {
            let flat: Vec<Value> = e.fields.iter()
                .flat_map(|(f, v)| [Value::BulkString(f.clone()), Value::BulkString(v.clone())])
                .collect(); 
            Value::Array(vec![Value::BulkString(e.id.clone()), Value::Array(flat)])
        }).collect();
        return Value::Array(
            vec![
                Value::Array(
                    vec![
                        Value::BulkString(key.clone()),
                        Value::Array(entries)
                    ]
                )
            ]
        )
    }

    Value::SimpleString("Err unknown command".to_string())
}

fn parse_entry_id(id: &str) -> Option<(u64, u64)> {
    let (ms, seq) = id.split_once('-')?;
    Some((ms.parse().ok()?, seq.parse().ok()?))
}

fn parse_range_bound(raw: &str, is_end: bool) -> Option<(u64, u64)> {
    if raw == "-" {
        return Some((0, 0));
    }
    if raw == "+" {
        return Some((u64::MAX, u64::MAX));
    }
    match raw.split_once('-') {
        Some((ms, seq)) => Some((ms.parse().ok()?, seq.parse().ok()?)),
        None => Some((raw.parse().ok()?, if is_end { u64::MAX } else { 0 })),
    }
}

fn resolve_id(id: &str, stream: &[StreamEntry]) -> Option<(u64, u64)> {
    if id == "*" {
        let ms: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        // Проверяем что в потоке есть уже ключ с этим ms если есть инкрементируем его seq
        let seq = match stream.last().and_then(|e| parse_entry_id(&e.id)) {
            Some((last_ms, last_seq)) if last_ms == ms => last_seq + 1,
            _ => 0,
        };

        return Some((ms, seq));
    }
    if let Some(ms_part) = id.strip_suffix("-*") {
        let ms: u64 = ms_part.parse().ok()?;
        let seq = match stream.last().and_then(|e| parse_entry_id(&e.id)) {
            Some((last_ms, last_seq)) if last_ms == ms => last_seq + 1,
            _ if ms == 0 => 1,
            _ => 0,
        };
        Some((ms, seq))
    } else {
        parse_entry_id(id)
    }
}

async fn push_command(
    arguments: &[Value],
    store: Store,
    push_left: bool
) -> Value {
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
        let mut shared = store.lock().await;

        let Shared { map, waiters} = &mut *shared;

        if let Some(entry) = map.get(key) && !matches!(entry.value, EntryValue::List(_)) {
            return Value::SimpleString("WRONGTYPE".to_string());
        }

        let entry = map.entry(key.clone()).or_insert_with(|| Entry {
            value: EntryValue::List(Vec::new()),
            expires_at: None
        });

        let EntryValue::List(list) = &mut entry.value else {
            return Value::SimpleString("WRONGTYPE".to_string());
        };

        if push_left {
            for el in &elements {
                list.insert(0, el.clone());
            }
        } else {
            for el in &elements {
                list.push(el.clone());
            }
        }

        let len = list.len() as i64;

        delivery_to_waiters(waiters, key, list);

        return Value::Integer(len);
    }
    return Value::SimpleString("ERR wrong number of arguments".to_string());
}

#[cfg(test)]
mod tests;
