use super::*;

fn bulk(s: &str) -> Value {
    Value::BulkString(s.to_string())
}

#[tokio::test]
async fn rpush_single_element() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));

    let cmd = vec![
        bulk("RPUSH"),
        bulk("list_key"),
        bulk("element"),
    ];

    let response = handle_command(cmd, store).await;
    assert_eq!(response.serialize(), ":1\r\n");
}

#[tokio::test]
async fn rpush_negative_bounds() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));

    let mut cmd = vec![
        bulk("RPUSH"),
        bulk("list_key"),
        bulk("a"),
        bulk("b"),
        bulk("c"),
        bulk("d"),
        bulk("e"),
    ];

    let mut response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":5\r\n");

    cmd = vec![
        bulk("LRANGE"),
        bulk("list_key"),
        bulk("-2"),
        bulk("-1"),
    ];

    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "*2\r\n$1\r\nd\r\n$1\r\ne\r\n");
}

#[tokio::test]
async fn lpush_command() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));

    let mut cmd = vec![
        bulk("LPUSH"),
        bulk("list_key"),
        bulk("c"),
    ];

    let mut response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":1\r\n");

    cmd = vec![
        bulk("LPUSH"),
        bulk("list_key"),
        bulk("b"),
        bulk("a"),
    ];

    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":3\r\n");

    cmd = vec![
        bulk("LRANGE"),
        bulk("list_key"),
        bulk("0"),
        bulk("-1"),
    ];

    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
}

#[tokio::test]
async fn llen_basic_behavior() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));

    let mut cmd = vec![
        bulk("LLEN"),
        bulk("missing"),
    ];

    let mut response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":0\r\n");

    cmd = vec![
        bulk("RPUSH"),
        bulk("list_key"),
        bulk("a"),
        bulk("b"),
        bulk("c"),
    ];

    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":3\r\n");

    cmd = vec![
        bulk("LLEN"),
        bulk("list_key"),
    ];

    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":3\r\n");
}

#[tokio::test]
async fn lpop_remove_one_element() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));
    let mut cmd = vec![
        bulk("RPUSH"),
        bulk("list_key"),
        bulk("one"),
        bulk("two"),
        bulk("three"),
    ];
    let mut response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), ":3\r\n");

    cmd = vec![
        bulk("LPOP"),
        bulk("list_key"),
    ];
    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "$3\r\none\r\n");

    cmd = vec![
        bulk("LRANGE"),
        bulk("list_key"),
        bulk("0"),
        bulk("-1"),
    ];
    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "*2\r\n$3\r\ntwo\r\n$5\r\nthree\r\n");

    cmd = vec![
        bulk("LPOP"),
        bulk("missing_list_key"),
    ];
    response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "$-1\r\n");

}

#[tokio::test]
async fn lpop_missing_keys() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));
    let cmd = vec![
        bulk("LPOP"),
        bulk("missing_key"),
        bulk("2"),
    ];
    let response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "*-1\r\n");

    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));
    let cmd = vec![
        bulk("LPOP"),
        bulk("missing_key"),
    ];
    let response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "$-1\r\n");
}

#[tokio::test]
async fn xadd_creates_stream() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));
    
    let cmd = vec![
        bulk("XADD"),
        bulk("stream_key"),
        bulk("0-1"),
        bulk("foo"),
        bulk("bar"),
    ];
    let response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "$3\r\n0-1\r\n");
    
    let cmd = vec![bulk("TYPE"), bulk("stream_key")];
    let response = handle_command(cmd, store.clone()).await;
    assert_eq!(response.serialize(), "+stream\r\n");
}

#[tokio::test]
async fn xrange_with_dash_start() {
    let store: Store = Arc::new(Mutex::new(
        Shared { 
            map: HashMap::new(),
            waiters: HashMap::new()
        }
    ));
    for id in ["0-1", "0-2", "0-3"] {
        let cmd = vec![
            bulk("XADD"),
            bulk("stream_key"),
            bulk(id),
            bulk("foo"),
            bulk("bar")
        ];
        handle_command(cmd, store.clone()).await;
    }
    let cmd = vec![
        bulk("XRANGE"),
        bulk("stream_key"),
        bulk("-"),
        bulk("0-2")
    ];
    let response = handle_command(cmd, store.clone()).await;
    assert_eq!(
        response.serialize(),
        "*2\r\n*2\r\n$3\r\n0-1\r\n*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n*2\r\n$3\r\n0-2\r\n*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
    )
}