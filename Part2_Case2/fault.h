#ifndef FAULT_H
#define FAULT_H

/* Per-connection fault injector.  Each serving thread owns one, so the
 * failure decisions of concurrent clients are independent and need no
 * locking.  The decision is taken once per 64 KB chunk, immediately
 * before that chunk is written to the socket (see send_file()).        */
typedef struct {
    double       p;     /* failure probability per chunk, 0.0 .. 1.0 */
    unsigned int seed;  /* thread-local rand_r() state               */
} fault_t;

/* salt = connection id, so every connection gets its own random stream.
 * Set env FAULT_SEED=<n> to make a whole run reproducible.            */
void fault_init(fault_t *f, double p, unsigned long salt);

/* Returns 1 if this chunk must NOT be sent (connection is to be cut). */
int  fault_should_fail(fault_t *f);

#endif
