#include "parallel.h"

#include <pthread.h>
#include <stdlib.h>

static void *worker(void *arg) { session_run((session_t *)arg); return NULL; }

int run_parallel(const char *ip, int port, const char *topic, const char *topic_dir,
                 const char *outdir, int nconn, int max_attempts, session_t *total) {
    session_t *s = calloc((size_t)nconn, sizeof *s);
    pthread_t *tid = calloc((size_t)nconn, sizeof *tid);
    for (int i = 0; i < nconn; i++) {
        session_init(&s[i], ip, port, topic, topic_dir, outdir, 1, i, nconn, max_attempts);
        pthread_create(&tid[i], NULL, worker, &s[i]);
    }
    int rc = 0;
    total->attempts = total->faults = 0;
    total->wire = total->payload = total->useful = 0;
    for (int i = 0; i < nconn; i++) {
        pthread_join(tid[i], NULL);
        total->attempts += s[i].attempts; total->faults += s[i].faults;
        total->wire += s[i].wire; total->payload += s[i].payload; total->useful += s[i].useful;
        if (s[i].status != 0) rc = 1;
    }
    free(s); free(tid);
    return rc;
}
