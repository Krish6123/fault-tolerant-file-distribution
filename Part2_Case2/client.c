/* Part II - Case 2 client: session management (checkpoint + RESUME).
 *   ./client <server_ip> <server_port> <topic> <output_dir> [max_attempts]
 * Keeps a checkpoint {file, bytes on disk}; after a dropped connection it reconnects and sends
 * RESUME so only the missing tail is transferred.  The checkpoint is also mirrored to
 * <output_dir>/.<topic>.session so a restarted client can resume too (deleted at END).        */
#include "session.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char *argv[]) {
    if (argc < 5 || argc > 6) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir> [max_attempts]\n", argv[0]);
        return 1;
    }
    const char *topic = argv[3];
    char tdir[MAX_PATH_LEN];
    snprintf(tdir, sizeof tdir, "%s/%s", argv[4], topic);
    if (mkdir_p(tdir) != 0) { perror("mkdir"); return 1; }
    signal(SIGPIPE, SIG_IGN);

    session_t s;
    session_init(&s, argv[1], atoi(argv[2]), topic, tdir, argv[4], 0, 0, 1, argc == 6 ? atoi(argv[5]) : 100000);
    double t0 = now_sec();
    session_run(&s);
    double dt = now_sec() - t0;

    int ok = s.status == 0;
    unsigned long long redundant = s.payload > (ok ? s.useful : 0) ? s.payload - (ok ? s.useful : 0) : 0;
    printf("Case 2: %s after %d connection(s) (%d drop(s)), %.3f s\n",
           ok ? "COMPLETE" : "FAILED", s.attempts, s.faults, dt);
    printf("STATS,case=2,topic=%s,status=%s,attempts=%d,faults=%d,useful_bytes=%llu,payload_bytes=%llu,"
           "redundant_bytes=%llu,wire_bytes=%llu,overhead_bytes=%llu,seconds=%.6f,goodput_MBps=%.3f,wire_MBps=%.3f\n",
           topic, ok ? "ok" : "failed", s.attempts, s.faults, ok ? s.useful : 0ULL, s.payload, redundant,
           s.wire, s.wire - (ok ? s.useful : 0), dt, dt > 0 && ok ? s.useful / dt / 1048576.0 : 0.0,
           dt > 0 ? s.wire / dt / 1048576.0 : 0.0);
    return ok ? 0 : 2;
}
