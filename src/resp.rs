use tokio::net::TcpStream;
use bytes::BytesMut;

pub enum Value {
    SimpleString(String),
    BulkString(String),
    Array(Vec<Value>),
}

impl Value {
    pub fn serialize(self) -> String {
        match self {
            Value::SimpleString(s) => format!("+{}\r\n", s),
            Value::Array(_) => todo!("array"),
            Value::BulkString(_) => todo!("bulk")
        }
    }
}

pub struct RespHandler {
    stream: TcpStream,
    buffer: BytesMut,
}

impl RespHandler {
    pub fn new(stream: TcpStream) -> Self {
        RespHandler {
            stream,
            buffer: BytesMut::with_capacity(512),
        }
    }

    pub async fn read_value(&mut self) -> Result<Value, anyhow::Error> {
        todo!("read");
    }

    pub async fn write_value(&mut self, value: Value) -> Result<(), anyhow::Error> {
        todo!("write");
    }
}
