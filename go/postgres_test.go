//go:build postgres

package main

import (
	"strings"
	"testing"
)

func TestPostgresRequiresExplicitSocket(t *testing.T) {
	for name, value := range map[string]string{
		"PGHOST": "/run/postgresql", "PGPORT": "5432", "PGDATABASE": "app",
		"PGUSER": "worker", "PGHOSTADDR": "", "PGSERVICE": "",
	} {
		t.Setenv(name, value)
	}
	reject := func(t *testing.T, root string) {
		t.Helper()
		if backend, err := openBackend(root, 1, 4); err == nil {
			backend.close()
			t.Fatal("accepted invalid cluster configuration")
		}
	}
	reject(t, t.TempDir())
	for _, tc := range []struct{ key, value string }{
		{"PGHOST", ""}, {"PGHOST", "127.0.0.1"}, {"PGHOST", "/tmp,/run"},
		{"PGHOST", "/" + strings.Repeat("x", 108)}, {"PGHOSTADDR", "127.0.0.1"},
		{"PGPORT", ""}, {"PGPORT", "05432"}, {"PGPORT", "0"}, {"PGPORT", "65536"},
		{"PGUSER", ""}, {"PGUSER", strings.Repeat("x", 64)}, {"PGDATABASE", "a\nb"},
		{"PGDATABASE", ""}, {"PGSERVICE", "other"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			reject(t, "@postgres")
		})
	}
}

func TestPostgresReplyFraming(t *testing.T) {
	for _, tc := range []struct {
		op, line, payload string
		valid             bool
	}{
		{"LOOKUP", "OK AT 127.0.0.1 65535 3600000", "", true},
		{"LOOKUP", "OK AT 127.0.0.1 1 0", "", false},
		{"LOOKUP", "OK AT 127.0.0.1 01 1", "", false},
		{"LOOKUP", "OK AT 127.0.0.1 65536 1", "", false},
		{"LOOKUP", "OK AT ::1 1 1", "", false},
		{"LOOKUP", "OK AT 127.0.0.1 1 1\n", "", false},
		{"LOOKUP", "ERR MISSING", "\x00", false},
		{"CLAIM", "OK LEASE " + strings.Repeat("e", 32), "", true},
		{"CLAIM", "OK LEASE " + strings.Repeat("e", 31), "", false},
		{"CLAIM", "OK", "", false},
		{"DROP", "OK", "", true},
		{"DROP", "ERR STALE", "", true},
		{"RENEW", "OK", "x", false},
	} {
		reply := dbReply{Line: tc.line, Payload: []byte(tc.payload)}
		if reply.valid(command{op: tc.op}) != tc.valid {
			t.Errorf("unexpected validation of %q with %d bytes", tc.line, len(tc.payload))
		}
	}
}
