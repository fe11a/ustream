mod broker;
mod protocol;

use std::env;
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use broker::{Broker, SharedBroker};
use protocol::{CommandReader, Reply, write_reply};

fn main() -> io::Result<()> {
    let addr = env::var("USTREAM_ADDR").unwrap_or_else(|_| "127.0.0.1:7171".to_string());
    let listener = TcpListener::bind(&addr)?;
    let broker = Arc::new(Mutex::new(Broker::default()));

    eprintln!("ustream listening on {addr}");
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let broker = Arc::clone(&broker);
                thread::spawn(move || {
                    if let Err(err) = handle_client(stream, broker) {
                        eprintln!("client error: {err}");
                    }
                });
            }
            Err(err) => eprintln!("accept error: {err}"),
        }
    }

    Ok(())
}

fn handle_client(stream: TcpStream, broker: SharedBroker) -> io::Result<()> {
    let reader = BufReader::new(stream.try_clone()?);
    let mut writer = BufWriter::new(stream);

    for command in CommandReader::new(reader) {
        let reply = match command {
            Ok(command) => broker::execute(command, &broker),
            Err(err) => Reply::Error(err.to_string()),
        };

        write_reply(&mut writer, reply)?;
        writer.flush()?;
    }

    Ok(())
}
