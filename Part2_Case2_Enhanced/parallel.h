#ifndef PARALLEL_H
#define PARALLEL_H

#include "session.h"

/* Runs `nconn` independent resumable sessions (one thread, one TCP connection each).
 * Session i downloads the files with index % nconn == i.  `total` receives the sums.
 * Returns 0 if every session completed.                                              */
int run_parallel(const char *ip, int port, const char *topic, const char *topic_dir,
                 const char *outdir, int nconn, int max_attempts, session_t *total);

#endif
