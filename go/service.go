package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"
)

type service struct {
	directories []directory
	limit       int
}

func newService(_ string, tenants, limit int) (*service, error) {
	if tenants < 1 || limit < 1 || limit > 4096 {
		return nil, errors.New("invalid directory size")
	}
	return &service{directories: make([]directory, tenants), limit: limit}, nil
}

// The directory owns no resources outside process memory.
func (*service) close() {}

type command struct {
	op, key, id string
	addr        netip.Addr
	port        int
	ttl         time.Duration
}

func parseCommand(args []string) (command, bool) {
	if len(args) < 2 || !nameValid(args[1]) {
		return command{}, false
	}
	cmd := command{op: args[0], key: args[1]}
	switch cmd.op {
	case "LOOKUP":
		return cmd, len(args) == 2
	case "CLAIM":
		if len(args) != 5 {
			return command{}, false
		}
		addr, err := netip.ParseAddr(args[2])
		port, ok := decimal(args[3], 65535)
		if err != nil || !addr.Is4() || !ok || port == 0 {
			return command{}, false
		}
		cmd.addr, cmd.port = addr, port
	case "RENEW", "DROP":
		if len(args) < 3 || !hexValid(args[2], 32) {
			return command{}, false
		}
		cmd.id = args[2]
		if cmd.op == "DROP" {
			return cmd, len(args) == 3
		}
		if len(args) != 4 {
			return command{}, false
		}
	default:
		return command{}, false
	}
	ms, ok := decimal(args[len(args)-1], 3_600_000)
	cmd.ttl = time.Duration(ms) * time.Millisecond
	return cmd, ok && ms >= 100
}

type lease struct {
	owner, id string
	addr      netip.Addr
	port      int
	expires   time.Time
}

type directory struct {
	mu      sync.Mutex
	records map[string]lease
	// Lower bound on the first expiry. Renewals may move it earlier.
	reapAfter time.Time
}

func (d *directory) note(expires time.Time) {
	if d.reapAfter.IsZero() || expires.Before(d.reapAfter) {
		d.reapAfter = expires
	}
}

func (d *directory) reap(now time.Time) {
	d.reapAfter = time.Time{}
	for key, item := range d.records {
		if now.Before(item.expires) {
			d.note(item.expires)
		} else {
			delete(d.records, key)
		}
	}
}

// apply runs under one tenant's lock. Its returned string owns all the
// data needed to reply after releasing the lock.
func (d *directory) apply(cmd command, owner string, limit int, now time.Time) string {
	item, found := d.records[cmd.key]
	live := found && now.Before(item.expires)
	if cmd.op == "CLAIM" {
		if live {
			return "ERR TAKEN"
		}
		if len(d.records) == limit && !now.Before(d.reapAfter) {
			d.reap(now)
		}
		if len(d.records) == limit {
			return "ERR FULL"
		}
		if d.records == nil {
			d.records = make(map[string]lease)
		}
		expires := now.Add(cmd.ttl)
		// Copy the name so an entry cannot retain the full request buffer.
		d.records[strings.Clone(cmd.key)] = lease{
			owner: owner, id: cmd.id, addr: cmd.addr, port: cmd.port, expires: expires,
		}
		d.note(expires)
		return "OK LEASE " + cmd.id
	}
	if !live {
		return "ERR MISSING"
	}
	if cmd.op == "LOOKUP" {
		ms := 1 + (item.expires.Sub(now)-1)/time.Millisecond
		return fmt.Sprintf("OK AT %s %d %d", item.addr, item.port, ms)
	}
	if owner != item.owner || subtle.ConstantTimeCompare([]byte(cmd.id), []byte(item.id)) != 1 {
		return "ERR STALE"
	}
	switch cmd.op {
	case "RENEW":
		item.expires = now.Add(cmd.ttl)
		d.records[strings.Clone(cmd.key)] = item
		d.note(item.expires)
	case "DROP":
		delete(d.records, cmd.key)
	default:
		return "ERR BAD"
	}
	return "OK"
}

func (s *service) handle(r *request) {
	cmd, ok := parseCommand(r.args)
	if !ok {
		r.reply("ERR BAD")
		return
	}
	if cmd.op == "CLAIM" {
		var id [16]byte
		if _, err := rand.Read(id[:]); err != nil {
			r.reply("ERR IO")
			return
		}
		cmd.id = hex.EncodeToString(id[:])
	}
	d := &s.directories[r.tenant]
	d.mu.Lock()
	now := time.Now()
	if !now.Before(r.deadline) {
		d.mu.Unlock()
		return
	}
	line := d.apply(cmd, r.principal, s.limit, now)
	d.mu.Unlock()
	r.reply(line)
}
