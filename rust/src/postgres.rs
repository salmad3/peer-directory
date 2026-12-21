//! One fixed statement per authenticated command. No replay after disconnects.

use crate::{Request, decimal};
use std::{
    env,
    future::poll_fn,
    io,
    os::unix::net::SocketAddr,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::{
    runtime::{Builder, Runtime},
    task::JoinHandle,
    time::timeout_at,
};
use tokio_postgres::{
    AsyncMessage, Client, Config, NoTls, Row,
    config::{SslMode, TargetSessionAttrs},
    types::Type,
};

const APPLY: &str = "SELECT result, payload FROM directory.apply(\
    $1::text, $2::text, $3::integer, $4::text, $5::bytea)";

pub(crate) struct Database {
    config: Config,
    limit: i32,
    idle: Mutex<Vec<Session>>,
    runtime: Runtime,
}

struct Session {
    client: Client,
    driver: JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        // Dropping only the query future would keep waiting for a response.
        // Do not send a cancellation request during a synchronous commit.
        self.driver.abort();
    }
}

impl Session {
    async fn connect(config: &Config) -> Result<Self, tokio_postgres::Error> {
        let (client, mut connection) = config.connect(NoTls).await?;
        let driver = tokio::spawn(async move {
            // PostgreSQL can issue a warning after committing only locally.
            // Stop before forwarding ReadyForQuery on any such notice.
            while let Some(Ok(message)) = poll_fn(|cx| connection.poll_message(cx)).await {
                if matches!(message, AsyncMessage::Notice(_)) {
                    break;
                }
            }
        });
        Ok(Self { client, driver })
    }
}

fn required(name: &str) -> io::Result<String> {
    env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

fn identifier(name: &str) -> io::Result<String> {
    let value = required(name)?;
    if value.len() > 63 || !value.bytes().all(|b| (32..=126).contains(&b)) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(value)
}

impl Database {
    pub(crate) fn new(limit: usize) -> io::Result<Self> {
        let host = required("PGHOST")?;
        if !Path::new(&host).is_absolute()
            || host.contains(',')
            || ["PGHOSTADDR", "PGSERVICE"]
                .iter()
                .any(|key| env::var_os(key).is_some_and(|s| !s.is_empty()))
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let port = decimal(&required("PGPORT")?, u16::MAX as usize)
            .filter(|n| *n != 0)
            .ok_or(io::ErrorKind::InvalidInput)?;
        SocketAddr::from_pathname(Path::new(&host).join(format!(".s.PGSQL.{port}")))?;
        let mut config = Config::new();
        config
            .host_path(host)
            .port(port as u16)
            .connect_timeout(Duration::from_secs(1))
            .user(identifier("PGUSER")?)
            .dbname(identifier("PGDATABASE")?)
            .application_name("directory-rust")
            .ssl_mode(SslMode::Disable)
            .target_session_attrs(TargetSessionAttrs::ReadWrite)
            .options(
                "-c synchronous_commit=remote_apply -c client_min_messages=warning \
                      -c statement_timeout=3500 -c lock_timeout=2500",
            );
        if let Some(password) = env::var_os("PGPASSWORD") {
            config.password(password.as_encoded_bytes());
        }
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        Ok(Self {
            config,
            limit: limit as i32,
            idle: Mutex::default(),
            runtime,
        })
    }

    async fn execute(
        &self,
        r: &Request,
        command: &str,
        body: &[u8],
        deadline: Instant,
    ) -> Option<Row> {
        // At most one session per worker. Hold the lock only for checkout
        // and return, never while connecting or waiting on the database.
        let cached = self.idle.lock().ok()?.pop();
        let session = match cached {
            Some(s) if !s.client.is_closed() => s,
            _ => Session::connect(&self.config).await.ok()?,
        };
        if Instant::now() >= deadline {
            return None;
        }
        // query_typed_one drains the stream through ReadyForQuery. The
        // earlier DataRow alone does not prove the transaction committed.
        let row = session
            .client
            .query_typed_one(
                APPLY,
                &[
                    (&r.tenant_name, Type::TEXT),
                    (&r.principal, Type::TEXT),
                    (&self.limit, Type::INT4),
                    (&command, Type::TEXT),
                    (&body, Type::BYTEA),
                ],
            )
            .await
            .ok()?;
        self.idle.lock().ok()?.push(session);
        Some(row)
    }

    pub(crate) fn apply(&self, r: &mut Request, args: &[&str], body: &[u8]) -> io::Result<()> {
        let command = args.join(" ");
        // Reserve time for a bounded ERR IO if the database stalls.
        let deadline = (r.deadline - Duration::from_millis(100))
            .min(Instant::now() + Duration::from_millis(4500));
        if Instant::now() >= deadline {
            return r.reply("ERR IO");
        }
        let row = self.runtime.block_on(async {
            timeout_at(deadline.into(), self.execute(r, &command, body, deadline))
                .await
                .ok()
                .flatten()
        });
        let Some((line, data)) = row.as_ref().and_then(|row| response(row, args)) else {
            return r.reply("ERR IO");
        };
        r.reply(line)?;
        r.write_all(data)
    }
}

fn response<'a>(row: &'a Row, args: &[&str]) -> Option<(&'a str, &'a [u8])> {
    if row.len() != 2 {
        return None;
    }
    validate(args, row.try_get(0).ok()?, row.try_get(1).ok()?)
}

fn validate<'a>(args: &[&str], line: &'a str, data: &'a [u8]) -> Option<(&'a str, &'a [u8])> {
    if line.len() > 512 {
        return None;
    }
    let fields: Vec<_> = line.split(' ').collect();
    let valid = match (args, fields.as_slice()) {
        (
            _,
            [
                "ERR",
                "BAD" | "BUSY" | "IO" | "FULL" | "MISSING" | "TAKEN" | "STALE",
            ],
        ) => true,
        (["RENEW" | "DROP", ..], ["OK"]) => true,
        (["CLAIM", ..], ["OK", "LEASE", id]) => crate::hex_valid(id, 32),
        (["LOOKUP", ..], ["OK", "AT", ip, port, ms]) => {
            ip.parse::<std::net::Ipv4Addr>().is_ok()
                && decimal(port, 65535)? > 0
                && decimal(ms, 3_600_000)? > 0
        }
        _ => false,
    };
    (valid && data.is_empty()).then_some((line, data))
}

#[cfg(test)]
mod tests {
    use super::validate;

    #[test]
    fn lookup_requires_a_complete_ipv4_endpoint_and_positive_lifetime() {
        let lookup = ["LOOKUP", "reports"];
        let valid = |line| validate(&lookup, line, b"").is_some();
        assert!(valid("OK AT 127.0.0.1 65535 3600000"));
        assert!(valid("OK AT 127.0.0.1 1 1"));
        assert!(!valid("OK AT 127.0.0.1 1 0"));
        assert!(!valid("OK AT 127.0.0.1 1 3600001"));
        assert!(!valid("OK AT 127.0.0.1 65536 1"));
        assert!(!valid("OK AT 127.0.0.1 01 1"));
        assert!(!valid("OK AT ::1 1 1"));
        assert!(!valid("OK AT 127.0.0.1 1 1\n"));
        assert!(!valid("OK"));
    }

    #[test]
    fn only_claim_can_return_a_lease_id_and_no_reply_can_include_data() {
        let id = "a".repeat(32);
        let line = format!("OK LEASE {id}");
        let claim = ["CLAIM", "reports", "127.0.0.1", "80", "500"];
        let drop = ["DROP", "reports", &id];
        assert!(validate(&claim, &line, b"").is_some());
        assert!(validate(&claim, &line[..line.len() - 1], b"").is_none());
        assert!(validate(&claim, &line, b"x").is_none());
        assert!(validate(&drop, &line, b"").is_none());
        assert!(validate(&drop, "OK", b"").is_some());
        assert!(validate(&drop, "ERR STALE", b"\0").is_none());
    }
}
