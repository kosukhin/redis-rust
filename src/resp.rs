use anyhow::Ok;
use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use bytes::BytesMut;

pub enum Value {
    SimpleString(String),
    SimpleError(String),
    BulkString(String),
    Array(Vec<Value>),
    Integer(i64),
    NullArray,
    NullBulkString,
}

impl Value {
    pub fn serialize(self) -> String {
        match self {
            Value::SimpleString(s) => format!("+{}\r\n", s),
            Value::SimpleError(s) => format!("-{}\r\n", s),
            Value::Array(values) => {
                let mut result = format!("*{}\r\n", values.len());
                for el in values {
                    result += &el.serialize();
                }
                result
            },
            Value::BulkString(s) => format!("${}\r\n{}\r\n", s.len(), s),
            Value::Integer(v) => format!(":{}\r\n", v),
            Value::NullBulkString => "$-1\r\n".to_string(),
            Value::NullArray => "*-1\r\n".to_string(),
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

        let value = self.parse_value()?;
        Ok(value)
    }

    pub async fn write_value(&mut self, value: Value) -> Result<(), anyhow::Error> {
        let response = value.serialize();
        self.stream.write_all(response.as_bytes()).await?;
        Ok(())
    }

    fn parse_value(&mut self) -> anyhow::Result<Value> {
        match self.buffer.first() {
            Some(&b'$') => self.parse_bulk_string(),
            Some(&b'*') => self.parse_array(),
            _ => anyhow::bail!("unknown RESP type"),
        }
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

    fn parse_array(&mut self)  -> anyhow::Result<Value> {
        if self.buffer[0] != b'*' {
            anyhow::bail!("not an array");
        }
        let pos = self.buffer
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| anyhow::anyhow!("no CRLF"))?;
        // &self.buffer[1..pos] - часть буфера с 1 включительно до post не включительно.
        let count: usize = std::str::from_utf8(&self.buffer[1..pos])?.parse()?;
        // Удалить заголовок из буфера, чтобы он начинался с первого элемента ($4\r\n...)
        let _ = self.buffer.split_to(pos + 2);
        let mut items: Vec<Value> = Vec::new();
        for _ in 0..count {
            items.push(self.parse_value()?);
        }
        Ok(Value::Array(items))
    }
}
