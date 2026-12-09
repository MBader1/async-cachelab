#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

#define UNFINISHED(name) do { \
    fprintf(stderr, "TODO cache.c: implement %s\n", name); \
    exit(EXIT_FAILURE); \
} while (0)

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Implemented by me: synchronization and in-flight state ---------- */

struct cache_sync {
    /* One mutex guards all cache state (hash index, policy list, pool, stats)
     * plus the in-flight table. One condition variable is shared by the fetch
     * throttle, coalesced waiters, PUT-behind-fetch waiters and the fetchers
     * waiting for their own waiters to drain; every waiter re-checks its own
     * predicate in a loop. */
    pthread_mutex_t lock;
    pthread_cond_t wait;

    struct in_flight{
        char key[KEY_BUF];
        int done;
        int outcome;
        int waiters;
        struct in_flight *next;
    } *in_flight_table;

    size_t active_fetches;
    int shutdown;
};

/* ---------- Implemented by me: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    /* Zero the cache, set up the pool, hash buckets and sync state.
     * Returns 0 on success, -1 on error (freeing anything partially built). */
    if (!cache){
        return -1;
    }

    memset(cache, 0, sizeof(*cache));

    if(pool_init(&cache->pool, pool_size, alloc_pol) != 0){
        return -1;
    }

    cache->bucket_count = BUCKET_COUNT;
    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(cache_entry_t *));

    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = (max_fetches < 1) ? 1 : max_fetches;
    cache->sync = calloc(1, sizeof(cache_sync_t));
    
    if (!cache->hash_buckets || !cache->sync) {
        free(cache->hash_buckets);
        free(cache->sync);
        cache->hash_buckets = NULL;
        cache->sync = NULL;
        pool_destroy(&cache->pool);
        return -1;
    }

    pthread_mutex_init(&cache->sync->lock, NULL);
    pthread_cond_init(&cache->sync->wait, NULL);

    return 0;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    /* Set the shutdown flag under the lock, emit SHUTDOWN, and broadcast so
     * every thread blocked on the throttle or on an in-flight key wakes up
     * and aborts. */
    pthread_mutex_lock(&cache->sync->lock);
    cache->sync->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);
    pthread_cond_broadcast(&cache->sync->wait);
    pthread_mutex_unlock(&cache->sync->lock);

}

void cache_destroy(cache_t *cache) {
    /* In-flight records live on fetchers' stacks and are drained before the
     * fetcher returns, so nothing in-flight remains to free here. */
    if(cache->sync) {
        pthread_mutex_destroy(&cache->sync->lock);
        pthread_cond_destroy(&cache->sync->wait);
        free(cache->sync);
        cache->sync = NULL;
    }

    pool_destroy(&cache->pool);

    if(cache->hash_buckets) {
        free(cache->hash_buckets);
        cache->hash_buckets = NULL;
    }
    
}

/* ---------- Implemented by me: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    /* Design: one lock, held for all metadata work and released only around
     * backing_fetch().
     *   1. Shutting down            -> ABORT.
     *   2. Key cached               -> HIT (set reference bit).
     *   3. Key already in flight    -> COALESCED_WAIT; sleep until the fetcher
     *                                  publishes an outcome (hit / fail / abort).
     *   4. Otherwise (fetcher path) -> MISS, register an in-flight record,
     *      wait for a throttle slot, unlock, backing_fetch(), relock, unlink
     *      the record, insert (or FETCH_FAIL / REJECT / ABORT), broadcast, and
     *      wait until all coalesced waiters have read the record before it
     *      goes out of scope. */
    
    pthread_mutex_lock(&cache->sync->lock);
    if (cache->sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&cache->sync->lock);
        return;
    }

    if(index_find(cache, req->key)) {
        index_find(cache, req->key)->reference_bit = 1;
        cache->hits++;
        output_event(ev, "HIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&cache->sync->lock);
        return;
    }
    
    struct in_flight *fl = cache->sync->in_flight_table;
    while (fl && strncmp(fl->key, req->key, KEY_MAX) != 0) {
        fl = fl->next;
    }

    if(fl) {
        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        fl->waiters++;
        
        while(!fl->done && !cache->sync->shutdown) {
            pthread_cond_wait(&cache->sync->wait, &cache->sync->lock);
        }

        if (cache->sync->shutdown || fl->outcome == 3) {
            output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        }
        else if(fl->outcome == 1) {
            cache_entry_t *found = index_find(cache, req->key);
            if (found) {
                found->reference_bit = 1;
            }
            cache->coalesced_hits++;
            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        } 
        else {
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        }
        
        fl->waiters--;
        pthread_cond_broadcast(&cache->sync->wait);
        pthread_mutex_unlock(&cache->sync->lock);
        return;
    }

    cache->misses++;
    output_event(ev, "MISS req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
    
    struct in_flight fli;
    memset(&fli, 0, sizeof(fli));
    memcpy(fli.key, req->key, KEY_MAX);
    fli.key[KEY_MAX] = '\0';
    fli.next = cache->sync->in_flight_table;
    cache->sync->in_flight_table = &fli;

    while (cache->sync->active_fetches >= cache->max_fetches && !cache->sync->shutdown) {
        pthread_cond_wait(&cache->sync->wait, &cache->sync->lock);
    }

    size_t fetched_size = 0;
    int fetch_result = 0;
    if(!cache->sync->shutdown){
        cache->sync->active_fetches++;
        cache->fetches++;
        cache->peak_fetches = (cache->sync->active_fetches > cache->peak_fetches) ? cache->sync->active_fetches : cache->peak_fetches;
        output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu", ev->req_seq, ev->client_id, req->key, cache->sync->active_fetches, cache->max_fetches);
        
        pthread_mutex_unlock(&cache->sync->lock);

        
        fetch_result = backing_fetch(req->key, &fetched_size);

        pthread_mutex_lock(&cache->sync->lock);
        cache->sync->active_fetches--;
    
    }
    
    struct in_flight **fly = &cache->sync->in_flight_table;
    while (*fly != &fli) {
        fly = &(*fly)->next;
    }

    *fly = fli.next;

    if (cache->sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        fli.outcome = 3;
    }
    else if(fetch_result != 0) {
        cache->fetch_fails++;
        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        fli.outcome = 2;
    }
    else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, fetched_size);
        
        if(fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE || allocate_and_insert(cache, req, fetched_size, ev) != 0) {
            cache->rejects++;
            output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, fetched_size);
            fli.outcome = 2;
        }
        else {
            fli.outcome = 1;
        }
    }

    fli.done = 1;

    pthread_cond_broadcast(&cache->sync->wait);
    while (fli.waiters > 0) {
        pthread_cond_wait(&cache->sync->wait, &cache->sync->lock);
    }
    pthread_mutex_unlock(&cache->sync->lock);
}

/* ---------- Implemented by me: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    /* A PUT must not mutate a key while a fetch for that key is in flight,
     * or the fetcher could insert a stale value over it. Wait for the fetch
     * to finish (or for shutdown), then reject oversized values before
     * touching any existing entry, then UPDATE (free old block) and insert. */
    
    pthread_mutex_lock(&cache->sync->lock);
    struct in_flight *fl;
    while (!cache->sync->shutdown) {
        fl = cache->sync->in_flight_table;
        while (fl && strncmp(fl->key, req->key, KEY_MAX) != 0) {
            fl = fl->next;
        }
        if (!fl) {
            break;
        }
        pthread_cond_wait(&cache->sync->wait, &cache->sync->lock);
    }

    if (cache->sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&cache->sync->lock);
        return;
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);

    if (req->size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);
        pthread_mutex_unlock(&cache->sync->lock);
        return;
    }

    if (index_find(cache, req->key)) {
        cache_entry_t *exist = index_find(cache, req->key);
        
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu", ev->req_seq, ev->client_id, req->key, exist->requested_size, req->size);
        
        cache->occupancy -= exist->requested_size;
        index_remove(cache, exist);
        policy_remove(cache, exist);
        pool_free(&cache->pool, exist->payload, ev);
    }

    if (allocate_and_insert(cache, req, req->size, ev) != 0) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);
    }

    pthread_mutex_unlock(&cache->sync->lock);
}
