use tokio::net::TcpStream;
use bytes::ByteMut;

pub enum Value {
    SimpleString(String),
    BulkString(String),
    Array(Vec<Value>),
}

impl Value {
    pub fn serialize(self) -> String {
        match self {
            Value::SimpleString(s) => format!("+{}\r\n", s),
        }
    }
}

pub struct RespHandler {
    stream: TcpStream,
    buffer: ByteMut,
}

impl RespHandler {
    pub fn new(stream: TcpStream) -> Self {
        RespHandler {
            stream,
            buffer: ByteMut::with_capacity(512),
        }
    }
    
    pub async fn read_value(&mut self) -> Result<Value> {
        
    }
    
    pub async fn write_value(&mut self, value: Value) -> Result<()> {
        
    }
}