package main

import (
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestLeaseClock(t *testing.T) {
	start := time.Now()
	var d directory
	check := func(when time.Duration, cmd command, want string) {
		t.Helper()
		got := d.apply(cmd, "alice", 1, start.Add(when))
		if got != want {
			t.Fatalf("%s at %s: got %q, want %q", cmd.op, when, got, want)
		}
	}
	claim := command{
		op: "CLAIM", key: "k", id: "a",
		addr: netip.MustParseAddr("192.0.2.1"), port: 80, ttl: time.Hour,
	}
	check(0, claim, "OK LEASE a")
	check(time.Millisecond, command{op: "RENEW", key: "k", id: "a", ttl: 100 * time.Millisecond}, "OK")
	at := 101 * time.Millisecond
	lookup := command{op: "LOOKUP", key: "k"}
	check(at-time.Millisecond-1, lookup, "OK AT 192.0.2.1 80 2")
	check(at-time.Millisecond, lookup, "OK AT 192.0.2.1 80 1")
	check(at-1, lookup, "OK AT 192.0.2.1 80 1")
	claim.key = "j"
	claim.id = "b"
	check(at-1, claim, "ERR FULL")
	check(at, lookup, "ERR MISSING")
	check(at, claim, "OK LEASE b")
}

func TestLeaseHandoff(t *testing.T) {
	var d directory
	now := time.Now()
	check := func(owner string, cmd command, want string) {
		t.Helper()
		if got := d.apply(cmd, owner, 1, now); got != want {
			t.Fatalf("%s by %s: got %q, want %q", cmd.op, owner, got, want)
		}
	}
	claim := command{
		op: "CLAIM", key: "a", id: "first", addr: netip.MustParseAddr("192.0.2.1"), port: 80, ttl: time.Second,
	}
	check("alice", claim, "OK LEASE first")
	check("alice", claim, "ERR TAKEN")
	check("alice", command{op: "RENEW", key: "a", id: "first", ttl: 2 * time.Second}, "OK")
	now = now.Add(time.Second)
	// The original deadline has arrived, but a renewal still holds the slot.
	other := claim
	other.key = "b"
	check("bob", other, "ERR FULL")
	old := command{op: "DROP", key: "a", id: "first"}
	check("bob", old, "ERR STALE")
	check("alice", old, "OK")
	check("alice", command{op: "LOOKUP", key: "a"}, "ERR MISSING")
	check("bob", old, "ERR MISSING")
	claim.id = "second"
	check("alice", claim, "OK LEASE second")
	check("alice", old, "ERR STALE")
	check("alice", command{op: "DROP", key: "a", id: "second"}, "OK")
}

func TestClaimGrammar(t *testing.T) {
	cmd, ok := parseCommand(strings.Fields("CLAIM tides 255.255.255.255 65535 3600000"))
	if !ok || cmd.port != 65535 || cmd.addr.String() != "255.255.255.255" || cmd.ttl != time.Hour {
		t.Fatalf("wrong upper bounds: %+v", cmd)
	}
	for _, bad := range []string{
		"CLAIM tides 127.0.0.01 80 100",
		"CLAIM tides ::ffff:127.0.0.1 80 100",
		"CLAIM tides 127.0.0.1 0 100",
		"CLAIM tides 127.0.0.1 1 99",
		"CLAIM tides 127.0.0.1 1 3600001",
		"CLAIM tides 127.0.0.1 1 100 extra",
	} {
		if _, ok := parseCommand(strings.Fields(bad)); ok {
			t.Errorf("accepted %q", bad)
		}
	}
}
