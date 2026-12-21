use crate::{Request, decimal, hex_valid, name_valid};
use std::{
    collections::HashMap,
    io,
    net::Ipv4Addr,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;

pub(crate) enum Service {
    Local(Local),
    #[cfg(feature = "postgres")]
    Replicated(Box<crate::postgres::Database>),
}

pub(crate) struct Local {
    tenants: Vec<Mutex<Directory>>,
    limit: usize,
}

enum Operation<'a> {
    Claim {
        id: String,
        ip: Ipv4Addr,
        port: u16,
        ttl: Duration,
    },
    Lookup,
    Renew {
        id: &'a str,
        ttl: Duration,
    },
    Drop {
        id: &'a str,
    },
}

fn ttl(raw: &str) -> Option<Duration> {
    let ms = decimal(raw, 3_600_000)?;
    (ms >= 100).then(|| Duration::from_millis(ms as u64))
}

// Validate the command and obtain any required entropy before taking the
// tenant lock. The clock sample inside the lock determines lease lifetime.
fn prepare<'a>(args: &[&'a str]) -> Result<(&'a str, Operation<'a>), &'static str> {
    const BAD: &str = "ERR BAD";
    let key = *args.get(1).filter(|s| name_valid(s)).ok_or(BAD)?;
    let operation = match args {
        ["CLAIM", _, address, number, ms] => {
            let ip = address.parse::<Ipv4Addr>().map_err(|_| BAD)?;
            let port = decimal(number, u16::MAX as usize)
                .filter(|&port| port != 0)
                .ok_or(BAD)?;
            let ttl = ttl(ms).ok_or(BAD)?;
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes).map_err(|_| "ERR IO")?;
            Operation::Claim {
                id: format!("{:032x}", u128::from_be_bytes(bytes)),
                ip,
                port: port as u16,
                ttl,
            }
        }
        ["LOOKUP", _] => Operation::Lookup,
        ["RENEW", _, id, ms] if hex_valid(id, 32) => Operation::Renew {
            id,
            ttl: ttl(ms).ok_or(BAD)?,
        },
        ["DROP", _, id] if hex_valid(id, 32) => Operation::Drop { id },
        _ => return Err(BAD),
    };
    Ok((key, operation))
}

struct Lease {
    ip: Ipv4Addr,
    port: u16,
    owner: String,
    id: String,
    expires: Instant,
}

#[derive(Default)]
struct Directory {
    records: HashMap<String, Lease>,
    // Conservative lower bound. A drop can leave it early, never late.
    reap_after: Option<Instant>,
}

fn note(earliest: &mut Option<Instant>, at: Instant) {
    *earliest = Some(earliest.map_or(at, |old| old.min(at)));
}

impl Directory {
    fn reap(&mut self, now: Instant) {
        self.reap_after = None;
        self.records.retain(|_, lease| {
            if now >= lease.expires {
                return false;
            }
            note(&mut self.reap_after, lease.expires);
            true
        });
    }

    fn apply(
        &mut self,
        key: &str,
        owner: &str,
        op: Operation<'_>,
        limit: usize,
        now: Instant,
    ) -> String {
        let live = self.records.get_mut(key).filter(|item| item.expires > now);
        match op {
            Operation::Claim { id, ip, port, ttl } => {
                if live.is_some() {
                    return "ERR TAKEN".into();
                }
                if self.records.len() == limit && self.reap_after.is_some_and(|at| at <= now) {
                    self.reap(now);
                }
                if self.records.len() == limit {
                    return "ERR FULL".into();
                }
                let reply = format!("OK LEASE {id}");
                let expires = now + ttl;
                self.records.insert(
                    key.into(),
                    Lease {
                        ip,
                        port,
                        owner: owner.into(),
                        id,
                        expires,
                    },
                );
                note(&mut self.reap_after, expires);
                reply
            }
            Operation::Lookup => {
                let Some(item) = live else {
                    return "ERR MISSING".into();
                };
                let ms = (item.expires - now).as_nanos().div_ceil(1_000_000);
                format!("OK AT {} {} {ms}", item.ip, item.port)
            }
            Operation::Renew { id, .. } | Operation::Drop { id } => {
                let Some(item) = live else {
                    return "ERR MISSING".into();
                };
                if item.owner != owner || !bool::from(item.id.as_bytes().ct_eq(id.as_bytes())) {
                    return "ERR STALE".into();
                }
                if let Operation::Renew { ttl, .. } = op {
                    item.expires = now + ttl;
                    note(&mut self.reap_after, item.expires);
                } else {
                    self.records.remove(key);
                }
                "OK".into()
            }
        }
    }
}

impl Local {
    pub(crate) fn new(_root: &Path, tenants: usize, limit: usize) -> io::Result<Self> {
        if tenants == 0 || !(1..=4096).contains(&limit) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid directory size",
            ));
        }
        Ok(Self {
            tenants: (0..tenants).map(|_| Mutex::default()).collect(),
            limit,
        })
    }
}

impl Service {
    pub(crate) fn new(root: &Path, tenants: usize, limit: usize) -> io::Result<Self> {
        // The binary and the explicit store selection must agree. A missing
        // database must never send a clustered worker back to local storage.
        let cluster = root.as_os_str() == "@postgres";
        if cluster != cfg!(feature = "postgres") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(feature = "postgres")]
        if cluster {
            let db = crate::postgres::Database::new(limit)?;
            return Ok(Self::Replicated(Box::new(db)));
        }
        Local::new(root, tenants, limit).map(Self::Local)
    }

    pub(crate) fn handle(&self, r: &mut Request, args: &[&str]) -> io::Result<()> {
        let (key, op) = match prepare(args) {
            Ok(pair) => pair,
            Err(line) => return r.reply(line),
        };
        let local = match self {
            Self::Local(local) => local,
            #[cfg(feature = "postgres")]
            Self::Replicated(db) => return db.apply(r, args, &[]),
        };
        let line = match local.tenants[r.tenant].lock() {
            Ok(mut table) => {
                let now = Instant::now();
                if now >= r.deadline {
                    return Ok(());
                }
                table.apply(key, &r.principal, op, local.limit, now)
            }
            Err(_) => "ERR IO".into(),
        };
        r.reply(&line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_a_store_that_does_not_match_the_build() {
        let other = if cfg!(feature = "postgres") {
            "."
        } else {
            "@postgres"
        };
        assert!(matches!(
            Service::new(Path::new(other), 1, 1),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn shorter_renewal_reclaims_the_slot_at_its_new_deadline() {
        let start = Instant::now();
        let mut table = Directory::default();
        let claim = |id: &str| Operation::Claim {
            id: id.into(),
            ip: Ipv4Addr::LOCALHOST,
            port: 80,
            ttl: Duration::from_secs(60),
        };
        let result = table.apply("k", "alice", claim("a"), 1, start);
        let id = result.strip_prefix("OK LEASE ").unwrap();
        let ttl = Duration::from_millis(100);
        let renew = Operation::Renew { id, ttl };
        assert_eq!(table.apply("k", "alice", renew, 1, start), "OK");
        let end = start + ttl;
        let last = end - Duration::from_nanos(1);
        let before = last - Duration::from_millis(1);
        assert_eq!(
            table.apply("k", "bob", Operation::Lookup, 1, before),
            "OK AT 127.0.0.1 80 2"
        );
        assert_eq!(
            table.apply("k", "bob", Operation::Lookup, 1, last),
            "OK AT 127.0.0.1 80 1"
        );
        assert_eq!(table.apply("j", "bob", claim("b"), 1, last), "ERR FULL");
        assert_eq!(
            table.apply("k", "bob", Operation::Lookup, 1, end),
            "ERR MISSING"
        );
        assert!(
            table
                .apply("j", "bob", claim("b"), 1, end)
                .starts_with("OK LEASE ")
        );
    }

    #[test]
    fn stale_withdrawal_cannot_cancel_a_replacement() {
        let mut d = Directory::default();
        let now = Instant::now();
        let claim = |id: &str| Operation::Claim {
            id: id.into(),
            ip: Ipv4Addr::LOCALHOST,
            port: 80,
            ttl: Duration::from_secs(1),
        };
        let old = || Operation::Drop { id: "first" };
        assert_eq!(
            d.apply("a", "alice", claim("first"), 1, now),
            "OK LEASE first"
        );
        assert_eq!(d.apply("a", "alice", claim("second"), 1, now), "ERR TAKEN");
        let extend = Operation::Renew {
            id: "first",
            ttl: Duration::from_secs(2),
        };
        assert_eq!(d.apply("a", "alice", extend, 1, now), "OK");
        let now = now + Duration::from_secs(1);
        assert_eq!(d.apply("b", "bob", claim("other"), 1, now), "ERR FULL");
        assert_eq!(d.apply("a", "bob", old(), 1, now), "ERR STALE");
        assert_eq!(d.apply("a", "alice", old(), 1, now), "OK");
        assert_eq!(
            d.apply("a", "alice", Operation::Lookup, 1, now),
            "ERR MISSING"
        );
        assert_eq!(d.apply("a", "bob", old(), 1, now), "ERR MISSING");
        assert_eq!(
            d.apply("a", "alice", claim("second"), 1, now),
            "OK LEASE second"
        );
        assert_eq!(d.apply("a", "alice", old(), 1, now), "ERR STALE");
        let fresh = Operation::Drop { id: "second" };
        assert_eq!(d.apply("a", "alice", fresh, 1, now), "OK");
    }

    #[test]
    fn claim_grammar() {
        let (key, cmd) =
            prepare(&["CLAIM", "tides", "255.255.255.255", "65535", "3600000"]).unwrap();
        let Operation::Claim { ip, port, ttl, id } = cmd else {
            panic!("expected a claim")
        };
        assert_eq!(key, "tides");
        assert_eq!(ip, Ipv4Addr::BROADCAST);
        assert_eq!(port, u16::MAX);
        assert_eq!(ttl, Duration::from_secs(3600));
        assert!(hex_valid(&id, 32));
        for bad in [
            "CLAIM tides 127.0.0.01 80 100",
            "CLAIM tides ::ffff:127.0.0.1 80 100",
            "CLAIM tides 127.0.0.1 0 100",
            "CLAIM tides 127.0.0.1 1 99",
            "CLAIM tides 127.0.0.1 1 3600001",
            "CLAIM tides 127.0.0.1 1 100 extra",
        ] {
            let words: Vec<_> = bad.split(' ').collect();
            assert!(matches!(prepare(&words), Err("ERR BAD")), "{bad}");
        }
    }
}
