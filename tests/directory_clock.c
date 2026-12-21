#include "../c/directory_table.h"

#include <stdio.h>

#define CHECK(condition)                                                                           \
    do {                                                                                           \
        if (!(condition)) {                                                                        \
            fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);                        \
            exit(EXIT_FAILURE);                                                                    \
        }                                                                                          \
    } while (0)

static void boundaries(void) {
    Directory d = {.limit = 1, .reap_after = UINT64_MAX};
    uint64_t now = 451, deadline = now + 100 * NS_PER_MS;
    Lease a = {.key = "atlas", .owner = "a", .id = "first", .expires = deadline};
    Lease b = {.key = "boreal", .owner = "b", .id = "second", .expires = deadline + 1};
    CHECK(claim_lease(&d, &a, now) == APPLIED);
    CHECK(remaining_ms(find_lease(&d, a.key, now), now) == 100);
    CHECK(remaining_ms(&a, deadline - NS_PER_MS - 1) == 2);
    CHECK(remaining_ms(&a, deadline - NS_PER_MS) == 1);
    CHECK(remaining_ms(find_lease(&d, a.key, deadline - 1), deadline - 1) == 1);
    CHECK(claim_lease(&d, &a, deadline - 1) == TAKEN);
    CHECK(claim_lease(&d, &b, deadline - 1) == FULL);
    CHECK(find_lease(&d, a.key, deadline) == NULL);
    CHECK(change_lease(&d, RENEW, &a, deadline) == MISSING);
    CHECK(change_lease(&d, DROP, &a, deadline) == MISSING);
    CHECK(claim_lease(&d, &b, deadline) == APPLIED);
    free(d.items);
}

static void moving_deadline(void) {
    Directory d = {.limit = 2, .reap_after = UINT64_MAX};
    Lease a = {.key = "a", .owner = "a", .id = "first", .expires = 1000};
    Lease b = {.key = "b", .owner = "b", .id = "second", .expires = 2000};
    Lease c = {.key = "c", .owner = "a", .id = "third", .expires = 2000};

    CHECK(claim_lease(&d, &a, 0) == APPLIED);
    CHECK(claim_lease(&d, &b, 0) == APPLIED);
    a.expires = 1500;
    CHECK(change_lease(&d, RENEW, &a, 999) == APPLIED);
    CHECK(claim_lease(&d, &c, 1000) == FULL);
    b.expires = 1200;
    CHECK(change_lease(&d, RENEW, &b, 1100) == APPLIED);
    CHECK(claim_lease(&d, &c, 1199) == FULL);
    CHECK(claim_lease(&d, &c, 1200) == APPLIED);
    CHECK(find_lease(&d, b.key, 1200) == NULL);
    CHECK(find_lease(&d, a.key, 1200) != NULL);
    free(d.items);
}

static void handoff(void) {
    Directory d = {.limit = 1, .reap_after = UINT64_MAX};
    Lease first = {.key = "atlas", .owner = "alice", .id = "a", .expires = 200};
    Lease next = {.key = "atlas", .owner = "alice", .id = "b", .expires = 400};
    Lease other = {.key = "atlas", .owner = "bob", .id = "b", .expires = 400};
    CHECK(claim_lease(&d, &first, 0) == APPLIED);
    CHECK(claim_lease(&d, &next, 200) == APPLIED);
    CHECK(change_lease(&d, DROP, &other, 201) == STALE);
    CHECK(change_lease(&d, DROP, &first, 202) == STALE);
    CHECK(change_lease(&d, DROP, &next, 203) == APPLIED);
    free(d.items);
}

/* Index the reference model directly by numeric key. It has no sort
 * order, capacity growth, compaction or earliest-expiry optimization. */
enum { KEYS = 43, LIMIT = 17 };

static uint32_t sample(void) {
    static uint32_t state = 42;
    state = state * 1664525u + 1013904223u;
    return state >> 8;
}

static void churn(void) {
    Directory d = {.limit = LIMIT, .reap_after = UINT64_MAX};
    Lease model[KEYS] = {0};
    for (size_t i = 0; i < KEYS; ++i)
        snprintf(model[i].key, sizeof model[i].key, "peer%zu", i);
    size_t full = 0, stale = 0, renewed = 0, dropped = 0;

    for (unsigned step = 1; step <= 20000; ++step) {
        uint64_t now = (uint64_t)step * NS_PER_MS;
        size_t live = 0;
        for (size_t i = 0; i < KEYS; ++i)
            live += model[i].expires > now;
        Lease *entry = &model[sample() % KEYS];
        Lease next = *entry;
        next.expires = now + (uint64_t)(100 + sample() % 200) * NS_PER_MS;
        int found = entry->expires > now;
        if (sample() % 3 == 0) {
            snprintf(next.id, sizeof next.id, "%032x", step);
            snprintf(next.owner, sizeof next.owner, "owner%u", sample() % 3);
            Result expect = found ? TAKEN : live == LIMIT ? FULL : APPLIED;
            CHECK(claim_lease(&d, &next, now) == expect);
            full += expect == FULL;
            if (expect == APPLIED)
                *entry = next;
        } else {
            Change op = sample() % 2 ? DROP : RENEW;
            int outdated = sample() % 3 == 0;
            if (outdated)
                next.id[0] = 'f';
            Result expect = !found ? MISSING : outdated ? STALE : APPLIED;
            CHECK(change_lease(&d, op, &next, now) == expect);
            stale += expect == STALE;
            if (expect == APPLIED) {
                renewed += op == RENEW;
                dropped += op == DROP;
                entry->expires = op == DROP ? 0 : next.expires;
            }
        }

        CHECK(d.count <= d.capacity && d.capacity <= LIMIT);
        for (size_t i = 1; i < d.count; ++i)
            CHECK(strcmp(d.items[i - 1].key, d.items[i].key) < 0);
        for (size_t i = 0; i < KEYS; ++i) {
            const Lease *actual = find_lease(&d, model[i].key, now);
            CHECK((actual != NULL) == (model[i].expires > now));
            if (actual) {
                CHECK(actual->expires == model[i].expires);
                CHECK(!strcmp(actual->owner, model[i].owner));
                CHECK(!strcmp(actual->id, model[i].id));
            }
        }
    }
    CHECK(full && stale && renewed && dropped);
    free(d.items);
}

int main(void) {
    boundaries();
    moving_deadline();
    handoff();
    churn();
    puts("Lease deadlines and 20000 model transitions passed");
    return 0;
}
