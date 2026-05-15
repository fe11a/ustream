use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufRead, Read, Write};

#[derive(Debug, PartialEq, Eq)]
pub struct Command {
    name: String,
    args: CommandArgs,
}

impl Command {
    pub fn new(name: impl Into<String>, args: impl Into<CommandArgs>) -> Self {
        Self {
            name: name.into(),
            args: args.into(),
        }
    }

    pub fn into_parts(self) -> (String, CommandArgs) {
        (self.name, self.args)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct CommandArgs {
    values: Vec<Vec<u8>>,
}

impl CommandArgs {
    pub fn into_values(self) -> Vec<Vec<u8>> {
        self.values
    }
}

impl From<Vec<Vec<u8>>> for CommandArgs {
    fn from(values: Vec<Vec<u8>>) -> Self {
        Self { values }
    }
}

pub struct CommandSpec {
    pub name: &'static str,
    pub params: &'static [ParamSpec],
}

impl CommandSpec {
    pub fn parse(&self, args: CommandArgs) -> Result<ParsedCommand, CommandParseError> {
        let values = args.into_values();
        if values.len() < self.min_arg_count() {
            return Err(CommandParseError::WrongArity);
        }

        let mut positional_index = 0;
        let positional_count = self
            .params
            .iter()
            .filter(|param| matches!(param.kind, ParamKind::Positional))
            .count();
        let option_values = &values[positional_count..];
        let mut parsed = HashMap::new();

        for param in self.params {
            match param.kind {
                ParamKind::Positional => {
                    let value = values
                        .get(positional_index)
                        .ok_or(CommandParseError::MissingArgument(param.name))?;
                    parsed.insert(param.name, parse_value(param, value)?);
                    positional_index += 1;
                }
                ParamKind::Option { token, required } => {
                    let value = find_option_value(option_values, token);
                    match (value, required) {
                        (Some(value), _) => {
                            parsed.insert(param.name, parse_value(param, value)?);
                        }
                        (None, true) => return Err(CommandParseError::MissingOption(token)),
                        (None, false) => {}
                    }
                }
            }
        }

        Ok(ParsedCommand { values: parsed })
    }

    fn min_arg_count(&self) -> usize {
        self.params
            .iter()
            .map(|param| match param.kind {
                ParamKind::Positional => 1,
                ParamKind::Option { required: true, .. } => 2,
                ParamKind::Option {
                    required: false, ..
                } => 0,
            })
            .sum()
    }

    pub fn usage_error(&self, reason: impl fmt::Display) -> Reply {
        Reply::Error(format!("ERR {reason}; usage: {self}"))
    }
}

impl fmt::Display for CommandSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)?;
        for param in self.params {
            match param.kind {
                ParamKind::Positional => write!(f, " {}", param.value.usage())?,
                ParamKind::Option {
                    token,
                    required: true,
                } => {
                    write!(f, " {} {}", token, param.value.usage())?;
                }
                ParamKind::Option {
                    token,
                    required: false,
                } => {
                    write!(f, " [{} {}]", token, param.value.usage())?;
                }
            }
        }
        Ok(())
    }
}

pub struct ParamSpec {
    pub name: &'static str,
    pub kind: ParamKind,
    pub value: ValueType,
}

impl ParamSpec {
    fn error_label(&self) -> &'static str {
        match self.kind {
            ParamKind::Positional => self.name,
            ParamKind::Option { token, .. } => token,
        }
    }
}

#[derive(Clone, Copy)]
pub enum ParamKind {
    Positional,
    Option { token: &'static str, required: bool },
}

#[derive(Clone, Copy)]
pub enum ValueType {
    Bytes { usage: &'static str },
    U64 { usage: &'static str },
}

impl ValueType {
    fn usage(self) -> &'static str {
        match self {
            ValueType::Bytes { usage } | ValueType::U64 { usage } => usage,
        }
    }
}

pub struct ParsedCommand {
    values: HashMap<&'static str, ParsedValue>,
}

impl ParsedCommand {
    pub fn bytes(&self, name: &'static str) -> &[u8] {
        match self.values.get(name) {
            Some(ParsedValue::Bytes(value)) => value,
            _ => panic!("missing parsed bytes param {name}"),
        }
    }

    pub fn u64(&self, name: &'static str) -> u64 {
        match self.values.get(name) {
            Some(ParsedValue::U64(value)) => *value,
            _ => panic!("missing parsed u64 param {name}"),
        }
    }
}

enum ParsedValue {
    Bytes(Vec<u8>),
    U64(u64),
}

#[derive(Debug, PartialEq, Eq)]
pub enum CommandParseError {
    WrongArity,
    MissingArgument(&'static str),
    MissingOption(&'static str),
    InvalidUtf8(&'static str),
    InvalidInteger(&'static str),
}

impl fmt::Display for CommandParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CommandParseError::WrongArity => write!(f, "wrong number of arguments"),
            CommandParseError::MissingArgument(name) => write!(f, "missing {name}"),
            CommandParseError::MissingOption(token) => write!(f, "missing {token}"),
            CommandParseError::InvalidUtf8(name) => write!(f, "{name} must be utf-8"),
            CommandParseError::InvalidInteger(name) => write!(f, "{name} must be an integer"),
        }
    }
}

fn parse_value(param: &ParamSpec, value: &[u8]) -> Result<ParsedValue, CommandParseError> {
    match param.value {
        ValueType::Bytes { .. } => Ok(ParsedValue::Bytes(value.to_vec())),
        ValueType::U64 { .. } => {
            let text = std::str::from_utf8(value)
                .map_err(|_| CommandParseError::InvalidUtf8(param.error_label()))?;
            text.parse::<u64>()
                .map(ParsedValue::U64)
                .map_err(|_| CommandParseError::InvalidInteger(param.error_label()))
        }
    }
}

fn find_option_value<'a>(args: &'a [Vec<u8>], token: &str) -> Option<&'a [u8]> {
    args.windows(2)
        .find(|pair| pair[0].eq_ignore_ascii_case(token.as_bytes()))
        .map(|pair| pair[1].as_slice())
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Simple(&'static str),
    Error(String),
}

pub struct CommandReader<R> {
    inner: R,
}

impl<R: BufRead> CommandReader<R> {
    pub fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: BufRead> Iterator for CommandReader<R> {
    type Item = io::Result<Command>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut prefix = [0; 1];
        match self.inner.read_exact(&mut prefix) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return None,
            Err(err) => return Some(Err(err)),
        }

        Some(match prefix[0] {
            b'*' => read_resp_command(&mut self.inner),
            b'\r' | b'\n' => Err(invalid_data("empty command")),
            first => read_inline_command(&mut self.inner, first),
        })
    }
}

pub fn write_reply<W: Write>(writer: &mut W, reply: Reply) -> io::Result<()> {
    match reply {
        Reply::Simple(value) => write!(writer, "+{value}\r\n"),
        Reply::Error(value) => write!(writer, "-{value}\r\n"),
    }
}

fn read_resp_command<R: BufRead>(reader: &mut R) -> io::Result<Command> {
    let count = read_decimal_line(reader)?;
    if count <= 0 {
        return Err(invalid_data("commands must include a name"));
    }

    let mut parts = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let mut prefix = [0; 1];
        reader.read_exact(&mut prefix)?;
        if prefix[0] != b'$' {
            return Err(invalid_data("expected bulk string argument"));
        }

        let len = read_decimal_line(reader)?;
        if len < 0 {
            return Err(invalid_data("null bulk string arguments are not supported"));
        }

        let mut part = vec![0; len as usize];
        reader.read_exact(&mut part)?;
        expect_crlf(reader)?;
        parts.push(part);
    }

    command_from_parts(parts)
}

fn read_inline_command<R: BufRead>(reader: &mut R, first: u8) -> io::Result<Command> {
    let mut line = vec![first];
    reader.read_until(b'\n', &mut line)?;
    trim_crlf(&mut line);

    let parts = line
        .split(|byte| byte.is_ascii_whitespace())
        .filter(|arg| !arg.is_empty())
        .map(|arg| arg.to_vec())
        .collect();
    command_from_parts(parts)
}

fn command_from_parts(mut parts: Vec<Vec<u8>>) -> io::Result<Command> {
    if parts.is_empty() {
        return Err(invalid_data("commands must include a name"));
    }

    let name = String::from_utf8(parts.remove(0))
        .map_err(|_| invalid_data("command names must be utf-8"))?
        .to_ascii_uppercase();

    Ok(Command::new(name, parts))
}

fn read_decimal_line<R: BufRead>(reader: &mut R) -> io::Result<i64> {
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line)?;
    trim_crlf(&mut line);

    let text = std::str::from_utf8(&line).map_err(|_| invalid_data("invalid decimal encoding"))?;
    text.parse::<i64>()
        .map_err(|_| invalid_data("invalid decimal value"))
}

fn expect_crlf<R: Read>(reader: &mut R) -> io::Result<()> {
    let mut crlf = [0; 2];
    reader.read_exact(&mut crlf)?;
    if crlf == *b"\r\n" {
        Ok(())
    } else {
        Err(invalid_data("expected CRLF"))
    }
}

fn trim_crlf(line: &mut Vec<u8>) {
    if line.ends_with(b"\n") {
        line.pop();
    }
    if line.ends_with(b"\r") {
        line.pop();
    }
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Cursor};

    #[test]
    fn reads_resp_bulk_string_commands() {
        let input = Cursor::new(
            b"*6\r\n$12\r\nCREATE-TOPIC\r\n$6\r\nevents\r\n$6\r\nSHARDS\r\n$1\r\n4\r\n$9\r\nRETENTION\r\n$4\r\n1000\r\n",
        );
        let mut reader = CommandReader::new(BufReader::new(input));

        assert_eq!(
            reader.next().unwrap().unwrap(),
            Command::new(
                "CREATE-TOPIC",
                vec![
                    b"events".to_vec(),
                    b"SHARDS".to_vec(),
                    b"4".to_vec(),
                    b"RETENTION".to_vec(),
                    b"1000".to_vec()
                ],
            )
        );
    }

    #[test]
    fn reads_inline_commands() {
        let input = Cursor::new(b"PING\r\n");
        let mut reader = CommandReader::new(BufReader::new(input));

        assert_eq!(
            reader.next().unwrap().unwrap(),
            Command::new("PING", Vec::new())
        );
    }

    #[test]
    fn writes_simple_replies() {
        let mut out = Vec::new();

        write_reply(&mut out, Reply::Simple("OK")).unwrap();

        assert_eq!(out, b"+OK\r\n");
    }
}
