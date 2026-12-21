//go:build postgres

package main

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgres struct {
	pool  *pgxpool.Pool
	limit int32
}

func databaseName(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := range len(s) {
		if s[i] < 32 || s[i] > 126 {
			return false
		}
	}
	return true
}

// The HA binary has no fallback to local state. Only the trusted local
// socket owner may route a connection to a different primary.
func openBackend(root string, _ int, limit int) (backend, error) {
	host := os.Getenv("PGHOST")
	port, ok := decimal(os.Getenv("PGPORT"), 65535)
	socket := filepath.Join(host, ".s.PGSQL."+os.Getenv("PGPORT"))
	if root != "@postgres" || !filepath.IsAbs(host) || strings.Contains(host, ",") ||
		len(socket) >= len(syscall.RawSockaddrUnix{}.Path) || !ok || port == 0 ||
		!databaseName(os.Getenv("PGDATABASE")) || !databaseName(os.Getenv("PGUSER")) ||
		os.Getenv("PGHOSTADDR") != "" || os.Getenv("PGSERVICE") != "" {
		return nil, errors.New("invalid PostgreSQL configuration")
	}
	cfg, err := pgxpool.ParseConfig("sslmode=disable target_session_attrs=read-write connect_timeout=1")
	if err != nil {
		return nil, errors.New("invalid connection options")
	}
	cfg.MaxConns = workers
	if raw, set := os.LookupEnv("DB_SESSIONS"); set {
		budget, ok := decimal(raw, workers)
		if !ok || budget < 4 {
			return nil, errors.New("DB_SESSIONS must be between 4 and 32")
		}
		cfg.MaxConns = int32(budget)
	}
	// pgx normally dials a second connection to send CancelRequest after
	// a timeout. That could release a synchronous commit before replication.
	// Allow exactly one Unix dial per pool connection and let the server
	// finish any pending commit, even when the client has disconnected.
	cfg.BeforeConnect = func(_ context.Context, c *pgx.ConnConfig) error {
		var dialed atomic.Bool
		dial := c.DialFunc
		c.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "unix" || address != socket || dialed.Swap(true) {
				return nil, errors.New("unexpected database dial")
			}
			return dial(ctx, network, address)
		}
		return nil
	}
	// pgx can spend 15 seconds draining a failed session. Close its
	// underlying socket on eviction so a stalled replica cannot hold
	// a pool slot or delay shutdown after the caller has timed out.
	cfg.BeforeClose = func(c *pgx.Conn) {
		if c.IsClosed() {
			_ = c.PgConn().Conn().Close()
		}
	}
	// Probe a reused session before sending a command. Only connection
	// acquisition can retry, never a submitted mutation.
	cfg.ShouldPing = func(_ context.Context, p pgxpool.ShouldPingParams) bool { return p.IdleDuration > 0 }
	cfg.PingTimeout = time.Second
	db := cfg.ConnConfig
	db.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	db.MaxProtocolMessageBodyLen = (1 << 20) + 4096
	db.RuntimeParams = map[string]string{
		"application_name": "directory-go",
		"options":          "-c synchronous_commit=remote_apply -c client_min_messages=warning -c statement_timeout=3500 -c lock_timeout=2500",
	}
	// Cancellation while waiting for synchronous replication can return a
	// successful row followed by a warning. Never acknowledge that row.
	db.OnNotice = func(c *pgconn.PgConn, notice *pgconn.Notice) {
		if notice.SeverityUnlocalized == "WARNING" || notice.Severity == "WARNING" {
			c.CustomData()["warning"] = true
		}
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, errors.New("cannot open connection pool")
	}
	return &postgres{pool: pool, limit: int32(limit)}, nil
}

func (s *postgres) concurrency() int { return int(s.pool.Stat().MaxConns()) }

func (s *postgres) close() { s.pool.Close() }

type dbReply struct {
	Line    string
	Payload []byte
}

func (s *postgres) apply(r *request, body []byte) (dbReply, bool) {
	// Reserve time for ERR IO even after queueing or a slow client.
	now := time.Now()
	deadline := r.deadline.Add(-100 * time.Millisecond)
	if !now.Before(deadline) {
		return dbReply{}, false
	}
	if deadline.Sub(now) > 4500*time.Millisecond {
		deadline = now.Add(4500 * time.Millisecond)
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	c, err := s.pool.Acquire(ctx)
	if err != nil {
		return dbReply{}, false
	}
	defer c.Release()

	if body == nil {
		body = []byte{} // Bind an empty bytea rather than SQL NULL.
	}
	// A startup or ping notice predates this command. Discard sessions
	// that warn during the statement, including statements that also fail.
	data := c.Conn().PgConn().CustomData()
	delete(data, "warning")
	var reply dbReply
	rows, err := c.Query(ctx, applySQL, r.tenantName, r.principal, s.limit, strings.Join(r.args, " "), body)
	if err == nil {
		// Drain the result through ReadyForQuery before exposing the header.
		reply, err = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[dbReply])
	}
	if data["warning"] != nil {
		_ = c.Conn().Close(ctx)
		return dbReply{}, false
	}
	return reply, err == nil && reply.Payload != nil
}

const applySQL = "SELECT result, payload FROM directory.apply($1::text, $2::text, $3::integer, $4::text, $5::bytea)"

func (s *postgres) handle(r *request) {
	cmd, ok := parseCommand(r.args)
	if !ok {
		r.reply("ERR BAD")
		return
	}
	result, ok := s.apply(r, nil)
	if !ok || !result.valid(cmd) {
		r.reply("ERR IO")
		return
	}
	r.reply(result.Line)
}

func (b dbReply) valid(cmd command) bool {
	if len(b.Line) > maxHeader || len(b.Payload) != 0 {
		return false
	}
	switch b.Line {
	case "ERR BAD", "ERR BUSY", "ERR IO", "ERR FULL", "ERR MISSING", "ERR TAKEN", "ERR STALE":
		return true
	}
	switch cmd.op {
	case "RENEW", "DROP":
		return b.Line == "OK"
	case "CLAIM":
		id, ok := strings.CutPrefix(b.Line, "OK LEASE ")
		return ok && hexValid(id, 32)
	case "LOOKUP":
		fields := strings.Split(b.Line, " ")
		if len(fields) != 5 || fields[0] != "OK" || fields[1] != "AT" {
			return false
		}
		ip, err := netip.ParseAddr(fields[2])
		port, ok := decimal(fields[3], 65535)
		ms, valid := decimal(fields[4], 3_600_000)
		return err == nil && ip.Is4() && ok && port > 0 && valid && ms > 0
	}
	return false
}
