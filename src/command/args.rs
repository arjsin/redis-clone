use bytes::Bytes;

use super::error::CommandError;
use crate::protocol::Resp;

/// Cursor over the arguments of a command, excluding the command name.
///
/// Command names are `'static` strings supplied by each parser, so argument
/// errors can refer to the command without allocating.
pub(super) struct Args {
    name: &'static str,
    items: std::vec::IntoIter<Resp>,
}

impl Args {
    pub(super) fn new(name: &'static str, items: Vec<Resp>) -> Self {
        Self {
            name,
            items: items.into_iter(),
        }
    }

    /// Read one required argument, converting it to `T`.
    pub(super) fn required<T: FromArg>(&mut self) -> Result<T, CommandError> {
        match self.items.next() {
            Some(arg) => T::from_arg(self.name, arg),
            None => Err(CommandError::WrongArity(self.name)),
        }
    }

    /// Read one optional argument, converting it to `T`.
    pub(super) fn optional<T: FromArg>(&mut self) -> Result<Option<T>, CommandError> {
        match self.items.next() {
            Some(arg) => T::from_arg(self.name, arg).map(Some),
            None => Ok(None),
        }
    }

    /// Read all remaining arguments, converting each to `T`.
    pub(super) fn remaining<T: FromArg>(&mut self) -> Result<Vec<T>, CommandError> {
        self.items
            .by_ref()
            .map(|arg| T::from_arg(self.name, arg))
            .collect()
    }

    /// Read the next option token, if any.
    pub(super) fn next_token(&mut self) -> Result<Option<Bytes>, CommandError> {
        self.optional()
    }

    /// Reject any arguments the command parser did not consume.
    pub(super) fn finish(&mut self) -> Result<(), CommandError> {
        if self.items.next().is_some() {
            return Err(CommandError::WrongArity(self.name));
        }
        Ok(())
    }
}

/// Conversion from one RESP argument to a typed command argument.
pub(super) trait FromArg: Sized {
    fn from_arg(cmd: &'static str, arg: Resp) -> Result<Self, CommandError>;
}

impl FromArg for Bytes {
    fn from_arg(cmd: &'static str, arg: Resp) -> Result<Self, CommandError> {
        match arg {
            Resp::BulkString(value) => Ok(value),
            _ => Err(CommandError::InvalidArguments(cmd)),
        }
    }
}

impl FromArg for i64 {
    fn from_arg(cmd: &'static str, arg: Resp) -> Result<Self, CommandError> {
        parse_integer(cmd, arg)
    }
}

impl FromArg for u64 {
    fn from_arg(cmd: &'static str, arg: Resp) -> Result<Self, CommandError> {
        parse_integer(cmd, arg)
    }
}

fn parse_integer<T>(cmd: &'static str, arg: Resp) -> Result<T, CommandError>
where
    T: std::str::FromStr,
{
    let bytes = Bytes::from_arg(cmd, arg)?;
    std::str::from_utf8(&bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(CommandError::InvalidInteger)
}
