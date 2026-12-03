use std::{error::Error, fmt};

use crate::protocol::Resp;

#[derive(Debug)]
pub enum CommandError {
    InvalidFrame,
    EmptyCommand,
    InvalidCommandName,
    UnknownCommand(String),
    WrongArity(&'static str),
    InvalidArguments(&'static str),
    InvalidInteger,
    InvalidPositiveInteger,
    Syntax,
    InvalidExpire(&'static str),
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFrame => f.write_str("ERR invalid frame type"),
            Self::EmptyCommand => f.write_str("ERR unexpected empty array frame"),
            Self::InvalidCommandName => f.write_str("ERR unexpected command type"),
            Self::UnknownCommand(name) => write!(f, "ERR unknown command '{name}'"),
            Self::WrongArity(cmd) => {
                write!(f, "ERR wrong number of arguments for '{cmd}' command")
            }
            Self::InvalidArguments(cmd) => {
                write!(f, "ERR invalid arguments for '{cmd}' command")
            }
            Self::InvalidInteger => f.write_str("ERR value is not an integer or out of range"),
            Self::InvalidPositiveInteger => {
                f.write_str("ERR value is out of range, must be positive")
            }
            Self::Syntax => f.write_str("ERR syntax error"),
            Self::InvalidExpire(cmd) => {
                write!(f, "ERR invalid expire time in '{cmd}' command")
            }
        }
    }
}

impl Error for CommandError {}

impl From<CommandError> for Resp {
    fn from(err: CommandError) -> Self {
        Resp::SimpleError(err.to_string())
    }
}
