use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::protocol::{Command, CommandArgs, CommandSpec, ParamKind, ParamSpec, Reply, ValueType};

pub type SharedBroker = Arc<Mutex<Broker>>;

#[derive(Default)]
pub struct Broker {
    topics: HashMap<Vec<u8>, u64>,
}

pub fn execute(command: Command, broker: &SharedBroker) -> Reply {
    let (name, args) = command.into_parts();
    match name.as_str() {
        "PING" => Reply::Simple("PONG"),
        "CREATE-TOPIC" => create_topic(args, broker),
        "PUBLISH" => publish(args, broker),
        _ => Reply::Error(format!("ERR unknown command '{name}'")),
    }
}

fn create_topic(args: CommandArgs, broker: &SharedBroker) -> Reply {
    let command = match CreateTopicCommand::parse(args) {
        Ok(command) => command,
        Err(reply) => return reply,
    };

    let mut broker = broker.lock().expect("broker lock poisoned");
    if broker.topics.contains_key(&command.topic) {
        return Reply::Error("ERR topic already exists".to_string());
    }

    broker.topics.insert(command.topic, command.shards);
    Reply::Simple("OK")
}

fn publish(args: CommandArgs, broker: &SharedBroker) -> Reply {
    let command = match PublishCommand::parse(args) {
        Ok(command) => command,
        Err(reply) => return reply,
    };

    let broker = broker.lock().expect("broker lock poisoned");
    if !broker.topics.contains_key(&command.topic) {
        return Reply::Error("ERR topic does not exist".to_string());
    }

    Reply::Error("ERR TODO publish is not implemented yet".to_string())
}

struct CreateTopicCommand {
    topic: Vec<u8>,
    shards: u64,
}

impl CreateTopicCommand {
    fn parse(args: CommandArgs) -> Result<Self, Reply> {
        let parsed = CREATE_TOPIC
            .parse(args)
            .map_err(|err| CREATE_TOPIC.usage_error(err))?;
        let shards = parsed.u64("shards");
        if shards == 0 {
            return Err(CREATE_TOPIC.usage_error("SHARDS must be greater than zero"));
        }

        Ok(Self {
            topic: parsed.bytes("topic").to_vec(),
            shards,
        })
    }
}

struct PublishCommand {
    topic: Vec<u8>,
    _key: Vec<u8>,
    _value: Vec<u8>,
}

impl PublishCommand {
    fn parse(args: CommandArgs) -> Result<Self, Reply> {
        let parsed = PUBLISH
            .parse(args)
            .map_err(|err| PUBLISH.usage_error(err))?;
        Ok(Self {
            topic: parsed.bytes("topic").to_vec(),
            _key: parsed.bytes("key").to_vec(),
            _value: parsed.bytes("value").to_vec(),
        })
    }
}

const CREATE_TOPIC_PARAMS: [ParamSpec; 3] = [
    ParamSpec {
        name: "topic",
        kind: ParamKind::Positional,
        value: ValueType::Bytes { usage: "<topic>" },
    },
    ParamSpec {
        name: "shards",
        kind: ParamKind::Option {
            token: "SHARDS",
            required: true,
        },
        value: ValueType::U64 { usage: "<count>" },
    },
    ParamSpec {
        name: "retention_ms",
        kind: ParamKind::Option {
            token: "RETENTION",
            required: false,
        },
        value: ValueType::U64 { usage: "<ms>" },
    },
];

const CREATE_TOPIC: CommandSpec = CommandSpec {
    name: "CREATE-TOPIC",
    params: &CREATE_TOPIC_PARAMS,
};

const PUBLISH_PARAMS: [ParamSpec; 3] = [
    ParamSpec {
        name: "topic",
        kind: ParamKind::Positional,
        value: ValueType::Bytes { usage: "<topic>" },
    },
    ParamSpec {
        name: "key",
        kind: ParamKind::Option {
            token: "KEY",
            required: true,
        },
        value: ValueType::Bytes { usage: "<key>" },
    },
    ParamSpec {
        name: "value",
        kind: ParamKind::Option {
            token: "VALUE",
            required: true,
        },
        value: ValueType::Bytes { usage: "<value>" },
    },
];

const PUBLISH: CommandSpec = CommandSpec {
    name: "PUBLISH",
    params: &PUBLISH_PARAMS,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_topics() {
        let broker = Arc::new(Mutex::new(Broker::default()));

        assert!(matches!(
            execute(
                Command::new(
                    "CREATE-TOPIC",
                    vec![b"events".to_vec(), b"SHARDS".to_vec(), b"4".to_vec()],
                ),
                &broker
            ),
            Reply::Simple("OK")
        ));

        let broker = broker.lock().unwrap();
        assert_eq!(broker.topics.get(b"events".as_slice()), Some(&4));
    }

    #[test]
    fn publish_is_a_todo() {
        let broker = Arc::new(Mutex::new(Broker::default()));
        broker.lock().unwrap().topics.insert(b"events".to_vec(), 4);

        assert!(matches!(
            execute(
                Command::new(
                    "PUBLISH",
                    vec![
                        b"events".to_vec(),
                        b"KEY".to_vec(),
                        b"k".to_vec(),
                        b"VALUE".to_vec(),
                        b"v".to_vec()
                    ],
                ),
                &broker
            ),
            Reply::Error(message) if message.contains("TODO")
        ));
    }

    #[test]
    fn returns_formatted_usage_errors() {
        let broker = Arc::new(Mutex::new(Broker::default()));

        assert!(matches!(
            execute(Command::new("CREATE-TOPIC", vec![b"events".to_vec()]), &broker),
            Reply::Error(message)
                if message == "ERR wrong number of arguments; usage: CREATE-TOPIC <topic> SHARDS <count> [RETENTION <ms>]"
        ));
        assert!(matches!(
            execute(
                Command::new(
                    "CREATE-TOPIC",
                    vec![b"events".to_vec(), b"SHARDS".to_vec(), b"nope".to_vec()],
                ),
                &broker,
            ),
            Reply::Error(message)
                if message == "ERR SHARDS must be an integer; usage: CREATE-TOPIC <topic> SHARDS <count> [RETENTION <ms>]"
        ));
    }
}
