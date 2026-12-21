#ifndef DIRECTORY_TABLE_H
#define DIRECTORY_TABLE_H

#include <openssl/crypto.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* One table per tenant. The caller serializes access and supplies the
 * monotonic time of the operation. No pointers into the table escape. */
enum { NS_PER_MS = 1000000, MAX_TTL_MS = 3600000 };

typedef struct {
    char key[65];
    char owner[65];
    char id[33];
    char ip[16];
    uint16_t port;
    uint64_t expires;
} Lease;

typedef struct {
    Lease *items;
    size_t count;
    size_t capacity;
    size_t limit;
    uint64_t reap_after;
} Directory;

typedef enum { APPLIED, MISSING, STALE, TAKEN, FULL, NO_MEMORY } Result;
typedef enum { RENEW, DROP } Change;

static size_t lower_bound(const Directory *d, const char *key) {
    size_t lo = 0, hi = d->count;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (strcmp(d->items[mid].key, key) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

static Lease *find_lease(Directory *d, const char *key, uint64_t now) {
    size_t i = lower_bound(d, key);
    if (i == d->count || strcmp(d->items[i].key, key) || now >= d->items[i].expires)
        return NULL;
    return &d->items[i];
}

static uint64_t remaining_ms(const Lease *live, uint64_t now) {
    return 1 + (live->expires - now - 1) / NS_PER_MS;
}

/* The hint can be early after a renewal or drop. It must never be late,
 * including when a renewal shortens the current lease. */
static void note_deadline(Directory *d, uint64_t expires) {
    if (expires < d->reap_after)
        d->reap_after = expires;
}

static void reap(Directory *d, uint64_t now) {
    size_t kept = 0;
    d->reap_after = UINT64_MAX;
    for (size_t i = 0; i < d->count; ++i) {
        if (d->items[i].expires > now) {
            note_deadline(d, d->items[i].expires);
            if (i != kept)
                d->items[kept] = d->items[i];
            ++kept;
        }
    }
    d->count = kept;
}

static Result claim_lease(Directory *d, const Lease *next, uint64_t now) {
    /* Expiry affects reads immediately. Compact only when space runs out. */
    if (d->count == d->capacity && now >= d->reap_after)
        reap(d, now);

    size_t i = lower_bound(d, next->key);
    if (i < d->count && !strcmp(d->items[i].key, next->key)) {
        if (d->items[i].expires > now)
            return TAKEN;
    } else {
        if (d->count == d->limit)
            return FULL;
        if (d->count == d->capacity) {
            size_t n = d->capacity ? 2 * d->capacity : 1;
            if (n > d->limit)
                n = d->limit;
            Lease *items = realloc(d->items, n * sizeof *items);
            if (!items)
                return NO_MEMORY;
            d->items = items;
            d->capacity = n;
        }
        if (i < d->count)
            memmove(d->items + i + 1, d->items + i, (d->count - i) * sizeof *d->items);
        ++d->count;
    }
    d->items[i] = *next;
    note_deadline(d, next->expires);
    return APPLIED;
}

static Result change_lease(Directory *d, Change op, const Lease *request, uint64_t now) {
    Lease *item = find_lease(d, request->key, now);
    if (!item)
        return MISSING;
    if (strcmp(item->owner, request->owner) ||
        CRYPTO_memcmp(item->id, request->id, sizeof item->id - 1))
        return STALE;

    if (op == RENEW) {
        item->expires = request->expires;
        note_deadline(d, item->expires);
    } else {
        size_t after = d->count - (size_t)(item - d->items) - 1;
        if (after)
            memmove(item, item + 1, after * sizeof *item);
        --d->count;
    }
    return APPLIED;
}

#endif
