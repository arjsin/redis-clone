mod args;
mod error;

use std::time::Duration;

use bytes::Bytes;

use self::args::Args;
use self::error::CommandError;
use crate::protocol::{Resp, RespCodec};
use crate::storage::StorageError;
use crate::storage_actor::StorageHandle;
use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::{codec::Framed, sync::CancellationToken};

pub async fn process(socket: TcpStream, storage: StorageHandle, shutdown: CancellationToken) {
    let mut framed = Framed::new(socket, RespCodec);
    loop {
        let frame = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            frame = framed.next() => frame,
        };
        let Some(frame) = frame else {
            break;
        };

        let sent = match frame {
            Ok(f) => match Command::try_from(f) {
                Ok(c) => {
                    let reply = c.execute(&storage).await.unwrap_or_else(Resp::from);
                    framed.send(reply).await
                }
                Err(e) => framed.send(Resp::from(e)).await,
            },
            Err(e) => {
                // A decode error leaves the stream desynced and can't be recovered,
                // so report and close it.
                let _ = framed.send(Resp::from(e)).await;
                break;
            }
        };
        if let Err(e) = sent {
            eprintln!("error while sending to client: {e}");
            break;
        }
    }
}

pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Set {
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
    },
    Get(Bytes),
    LPop {
        key: Bytes,
        count: Option<usize>,
    },
    LPush {
        key: Bytes,
        values: Vec<Bytes>,
    },
    RPush {
        key: Bytes,
        values: Vec<Bytes>,
    },
    LLen(Bytes),
    LRange {
        key: Bytes,
        start: i64,
        stop: i64,
    },
}

impl TryFrom<Resp> for Command {
    type Error = CommandError;

    fn try_from(value: Resp) -> Result<Self, Self::Error> {
        let Resp::Array(mut items) = value else {
            return Err(CommandError::InvalidFrame);
        };
        if items.is_empty() {
            return Err(CommandError::EmptyCommand);
        }
        let Resp::BulkString(name) = items.remove(0) else {
            return Err(CommandError::InvalidCommandName);
        };
        let name = String::from_utf8_lossy(&name).to_ascii_lowercase();

        match name.as_str() {
            "ping" => {
                let mut args = Args::new("ping", items);
                let message = args.optional()?;
                args.finish()?;
                Ok(Command::Ping(message))
            }
            "echo" => {
                let mut args = Args::new("echo", items);
                let message = args.required()?;
                args.finish()?;
                Ok(Command::Echo(message))
            }
            "set" => {
                let mut args = Args::new("set", items);
                let key = args.required()?;
                let value = args.required()?;
                let mut expire_in = None;

                while let Some(token) = args.next_token()? {
                    if token.eq_ignore_ascii_case(b"px") {
                        let ms: u64 = args.required()?;
                        if ms == 0 {
                            return Err(CommandError::InvalidExpire("set"));
                        }
                        expire_in = Some(Duration::from_millis(ms));
                    } else {
                        return Err(CommandError::Syntax);
                    }
                }

                args.finish()?;
                Ok(Command::Set {
                    key,
                    value,
                    expire_in,
                })
            }
            "get" => {
                let mut args = Args::new("get", items);
                let key = args.required()?;
                args.finish()?;
                Ok(Command::Get(key))
            }
            "lpop" => {
                let mut args = Args::new("lpop", items);
                let key = args.required()?;
                let count: Option<i64> = args.optional()?;
                args.finish()?;
                let count = match count {
                    Some(count) => Some(
                        usize::try_from(count).map_err(|_| CommandError::InvalidPositiveInteger)?,
                    ),
                    None => None,
                };
                Ok(Command::LPop { key, count })
            }
            "lpush" => {
                let mut args = Args::new("lpush", items);
                let key = args.required()?;
                let values: Vec<Bytes> = args.remaining()?;
                if values.is_empty() {
                    return Err(CommandError::WrongArity("lpush"));
                }
                args.finish()?;
                Ok(Command::LPush { key, values })
            }
            "rpush" => {
                let mut args = Args::new("rpush", items);
                let key = args.required()?;
                let values: Vec<Bytes> = args.remaining()?;
                if values.is_empty() {
                    return Err(CommandError::WrongArity("rpush"));
                }
                args.finish()?;
                Ok(Command::RPush { key, values })
            }
            "llen" => {
                let mut args = Args::new("llen", items);
                let key = args.required()?;
                args.finish()?;
                Ok(Command::LLen(key))
            }
            "lrange" => {
                let mut args = Args::new("lrange", items);
                let key = args.required()?;
                let start = args.required()?;
                let stop = args.required()?;
                args.finish()?;
                Ok(Command::LRange { key, start, stop })
            }
            _ => Err(CommandError::UnknownCommand(name.to_owned())),
        }
    }
}

impl Command {
    async fn execute(self, storage: &StorageHandle) -> Result<Resp, StorageError> {
        match self {
            Command::Ping(None) => Ok(Resp::SimpleString("PONG".to_string())),
            Command::Ping(Some(message)) => Ok(Resp::BulkString(message)),
            Command::Echo(message) => Ok(Resp::BulkString(message)),
            Command::Set {
                key,
                value,
                expire_in,
            } => {
                storage.set(key, value, expire_in).await?;
                Ok(Resp::SimpleString("OK".to_string()))
            }
            Command::Get(key) => Ok(match storage.get(key).await? {
                Some(value) => Resp::BulkString(value),
                None => Resp::Null,
            }),
            Command::LPop { key, count } => {
                let popped = storage.lpop(key, count).await?;
                match count {
                    None => Ok(match popped.and_then(|values| values.into_iter().next()) {
                        Some(value) => Resp::BulkString(value),
                        None => Resp::Null,
                    }),
                    Some(_) => Ok(match popped {
                        Some(values) => {
                            Resp::Array(values.into_iter().map(Resp::BulkString).collect())
                        }
                        None => Resp::NullArray,
                    }),
                }
            }
            Command::LPush { key, values } => {
                Ok(Resp::Integer(storage.lpush(key, values).await? as i64))
            }
            Command::RPush { key, values } => {
                Ok(Resp::Integer(storage.rpush(key, values).await? as i64))
            }
            Command::LLen(key) => Ok(Resp::Integer(storage.llen(key).await? as i64)),
            Command::LRange { key, start, stop } => Ok(Resp::Array(
                storage
                    .lrange(key, start, stop)
                    .await?
                    .into_iter()
                    .map(Resp::BulkString)
                    .collect(),
            )),
        }
    }
}

impl From<StorageError> for Resp {
    fn from(err: StorageError) -> Self {
        Resp::SimpleError(err.to_string())
    }
}
