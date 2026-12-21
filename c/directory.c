#include "directory_table.h"
#include "postgres.h"
#include "service.h"

#include <arpa/inet.h>
#include <inttypes.h>
#include <openssl/rand.h>
#include <pthread.h>
#include <stdio.h>
#include <time.h>

typedef struct {
    Directory table;
    pthread_mutex_t lock;
} Tenant;

static Tenant *directory;
static size_t initialized;

bool service_init(const char *root, size_t tenants, size_t limit) {
    (void)root;
    if (!tenants || !limit || limit > 4096)
        return false;
    directory = calloc(tenants, sizeof *directory);
    if (!directory)
        return false;

    for (; initialized < tenants; ++initialized) {
        Tenant *t = directory + initialized;
        t->table.limit = limit;
        t->table.reap_after = UINT64_MAX;
        if (pthread_mutex_init(&t->lock, NULL) != 0) {
            service_destroy();
            return false;
        }
    }
    return true;
}

void service_destroy(void) {
    while (initialized) {
        Tenant *t = directory + --initialized;
        pthread_mutex_destroy(&t->lock);
        free(t->table.items);
    }
    free(directory);
    directory = NULL;
}

typedef struct {
    enum { CREATE, READ, EXTEND, REMOVE } action;
    Lease lease;
    uint64_t ttl_ms;
} Command;

static bool parse_ttl(const char *s, Command *cmd) {
    return decimal(s, MAX_TTL_MS, &cmd->ttl_ms) && cmd->ttl_ms >= 100;
}

static bool parse(const Request *r, Command *cmd) {
    char **v = r->argv;
    size_t n = r->argc;
    if (n < 2 || !name_valid(v[1]))
        return false;
    strcpy(cmd->lease.key, v[1]);
    strcpy(cmd->lease.owner, r->principal);

    if (n == 2 && !strcmp(v[0], "LOOKUP")) {
        cmd->action = READ;
        return true;
    }

    if (n == 5 && !strcmp(v[0], "CLAIM")) {
        struct in_addr addr;
        uint64_t port;
        cmd->action = CREATE;
        if (inet_pton(AF_INET, v[2], &addr) != 1 ||
            !inet_ntop(AF_INET, &addr, cmd->lease.ip, sizeof cmd->lease.ip) ||
            strcmp(cmd->lease.ip, v[2]) || !decimal(v[3], UINT16_MAX, &port) || !port)
            return false;
        cmd->lease.port = (uint16_t)port;
        return parse_ttl(v[4], cmd);
    }

    if (n < 3 || !hex_valid(v[2], 32))
        return false;
    strcpy(cmd->lease.id, v[2]);
    if (n == 4 && !strcmp(v[0], "RENEW")) {
        cmd->action = EXTEND;
        return parse_ttl(v[3], cmd);
    }
    cmd->action = REMOVE;
    return n == 3 && !strcmp(v[0], "DROP");
}

static bool now_ns(uint64_t *now) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return false;
    *now = (uint64_t)ts.tv_sec * 1000000000 + (uint64_t)ts.tv_nsec;
    return *now <= UINT64_MAX - (uint64_t)MAX_TTL_MS * NS_PER_MS;
}

enum { RESPONSE_SIZE = 64 };

static const char *execute(Directory *table, Command *cmd, int64_t deadline_ms, char *out) {
    uint64_t now;
    if (!now_ns(&now))
        return "ERR IO";
    if (now / NS_PER_MS >= (uint64_t)deadline_ms)
        return NULL;
    Lease *item = &cmd->lease;
    if (cmd->action == READ) {
        const Lease *live = find_lease(table, item->key, now);
        if (!live)
            return "ERR MISSING";
        snprintf(out, RESPONSE_SIZE, "OK AT %s %u %" PRIu64, live->ip, (unsigned)live->port,
                 remaining_ms(live, now));
        return out;
    }

    item->expires = now + cmd->ttl_ms * NS_PER_MS;
    if (cmd->action == CREATE) {
        Result result = claim_lease(table, item, now);
        if (result == TAKEN)
            return "ERR TAKEN";
        if (result == FULL)
            return "ERR FULL";
        if (result != APPLIED)
            return "ERR IO";
        snprintf(out, RESPONSE_SIZE, "OK LEASE %s", item->id);
        return out;
    }

    Change change = cmd->action == EXTEND ? RENEW : DROP;
    Result result = change_lease(table, change, item, now);
    if (result == MISSING)
        return "ERR MISSING";
    return result == STALE ? "ERR STALE" : "OK";
}

void service_handle(Request *r) {
    Command cmd = {0};
    if (!parse(r, &cmd)) {
        reply(r, "ERR BAD");
        return;
    }
#ifdef WITH_POSTGRES
    postgres_execute(r, NULL, 0);
    return;
#endif
    if (cmd.action == CREATE) {
        unsigned char random[16];
        if (RAND_bytes(random, sizeof random) != 1) {
            reply(r, "ERR IO");
            return;
        }
        hex_encode(random, sizeof random, cmd.lease.id);
    }

    /* Capture both time and response under the same tenant lock. Sending
     * to a slow reader must never block another operation on this tenant. */
    Tenant *t = directory + r->tenant;
    char response[RESPONSE_SIZE];
    pthread_mutex_lock(&t->lock);
    const char *line = execute(&t->table, &cmd, r->deadline_ms, response);
    pthread_mutex_unlock(&t->lock);
    if (line)
        reply(r, "%s", line);
}
