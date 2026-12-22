use anyhow::Ok;
use tokio::net::TcpStream;
use tokio::io::AsyncReadExt;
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
            Value::Array(_) => todo!(),
            Value::BulkString(s) => format!("${}\r\n{}\r\n", s.len(), s)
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
        let n = self.stream.read_buf(&mut self.buffer).await?;

        if n == 0 {
            anyhow::bail!("connection closed");
        }

        let value = self.parse_bulk_string()?;
        Ok(value)
    }

    pub async fn write_value(&mut self, value: Value) -> Result<(), anyhow::Error> {
        todo!("write");
    }

    fn parse_bulk_string(&mut self) -> anyhow::Result<Value> {
        if self.buffer[0] != b'$' {
            anyhow::bail!("not a bulk string");
        }
        let pos = self.buffer
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| anyhow::anyhow!("no CRLF"))?;
        let len: usize = std::str::from_utf8(&self.buffer[1..pos])?.parse()?;
        if self.buffer.len() < pos + 2 + len + 2 {
            anyhow::bail!("incomplete bulk string");
        }
        let data = std::str::from_utf8(&self.buffer[pos + 2..pos + 2 + len])?.to_string();
        let _ = self.buffer.split_to(pos + 2 + len + 2);
        Ok(Value::BulkString(data))
    }
}
