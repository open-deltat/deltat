//! The program itself, started and stopped the way an operator or a deployment does it.

use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tokio_postgres::NoTls;
use ulid::Ulid;

struct Server(Child);

/// A test that fails must not leave its server running.
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Server {
    fn start(data_dir: &PathBuf, port: u16) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_deltat"))
            .env("DELTAT_DATA_DIR", data_dir)
            .env("DELTAT_BIND", "127.0.0.1")
            .env("DELTAT_PORT", port.to_string())
            .env("DELTAT_PASSWORD", "deltat")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self(child)
    }

    fn wait_until_listening(&mut self) {
        let mut log = BufReader::new(self.0.stdout.take().unwrap()).lines();
        assert!(log.any(|line| line.unwrap().contains("listening on")), "the server ended before it listened");
        std::thread::spawn(move || log.for_each(drop));
    }

    /// How it ended, or None if it still runs after `limit`.
    fn ended_within(&mut self, limit: Duration) -> Option<ExitStatus> {
        let started = Instant::now();
        while started.elapsed() < limit {
            if let Some(status) = self.0.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        None
    }

    fn error_output(&mut self) -> String {
        let mut text = String::new();
        self.0.stderr.take().unwrap().read_to_string(&mut text).unwrap();
        text
    }
}

fn data_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("deltat_server_test_{}", Ulid::new()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Two servers on one folder each accept the same time, and a compaction by one throws away what the
/// other has written. A deployment that starts the new version before it stops the old one does that.
#[test]
fn a_second_server_on_the_same_folder_refuses_to_start() {
    let dir = data_dir();
    let mut first = Server::start(&dir, free_port());
    first.wait_until_listening();

    let mut second = Server::start(&dir, free_port());
    let ended = second.ended_within(Duration::from_secs(5)).expect("a second server runs on the same folder");
    assert!(!ended.success());
    let said = second.error_output();
    assert!(said.contains("another deltat"), "{said}");

    // However the first one ended, its folder is free again.
    drop(first);
    Server::start(&dir, free_port()).wait_until_listening();
}

#[cfg(unix)]
#[test]
fn a_folder_it_cannot_write_to_stops_the_server_at_the_start() {
    use std::os::unix::fs::PermissionsExt;
    let dir = data_dir();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    let ended = Server::start(&dir, free_port()).ended_within(Duration::from_secs(5));
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!ended.expect("the server runs although it can write nothing").success());
}

/// The log goes to a file on a disk that is full, or to a collector that has gone.
#[tokio::test]
async fn a_server_that_cannot_write_its_log_keeps_answering() {
    let port = free_port();
    let mut server = Server::start(&data_dir(), port);
    let mut log = BufReader::new(server.0.stdout.take().unwrap());
    while !{
        let mut line = String::new();
        log.read_line(&mut line).unwrap();
        line.contains("listening on")
    } {}
    drop(log);
    drop(server.0.stderr.take());

    let url = format!("host=127.0.0.1 port={port} user=deltat password=deltat dbname=test");
    for _ in 0..3 {
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await.expect("the server is gone");
        tokio::spawn(connection);
        client.batch_execute("SELECT * FROM resources").await.unwrap();
    }
}

/// An app keeps its connections open. Nobody can connect while the server waits for them to close.
#[cfg(unix)]
#[tokio::test]
async fn a_server_told_to_stop_does_not_wait_for_idle_connections() {
    let port = free_port();
    let mut server = Server::start(&data_dir(), port);
    server.wait_until_listening();
    let url = format!("host=127.0.0.1 port={port} user=deltat password=deltat dbname=test");
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(connection);
    client.batch_execute(&format!("INSERT INTO resources (id, capacity) VALUES ('{}', 1)", Ulid::new())).await.unwrap();

    Command::new("kill").arg(server.0.id().to_string()).status().unwrap();
    let ended = server.ended_within(Duration::from_secs(3)).expect("still waiting for an idle connection");
    assert!(ended.success());
}
