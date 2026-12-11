/* Part II - Case 2 Enhanced client: N parallel TCP connections, each an independent resumable session.
 *   ./client <server_ip> <server_port> <topic> <output_dir> [num_connections=4] [max_attempts=1000]
 * 1. control connection:  GET <topic> PARALLEL <N>  ->  OK <nfiles> <total_bytes>
 * 2. N data connections:  STREAM <topic> <i> <N>  (RESUME <topic> <i> <N> <file> <off> after a drop)  */
#include "parallel.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char *argv[]) {
    if (argc < 5 || argc > 7) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir> [num_connections] [max_attempts]\n", argv[0]);
        return 1;
    }
    const char *ip = argv[1], *topic = argv[3];
    int port = atoi(argv[2]);
    int nconn = argc >= 6 ? atoi(argv[5]) : 4;
    int max_attempts = argc == 7 ? atoi(argv[6]) : 100000;
    if (nconn < 1 || nconn > 256) { fprintf(stderr, "num_connections must be 1..256\n"); return 1; }
    char tdir[MAX_PATH_LEN];
    snprintf(tdir, sizeof tdir, "%s/%s", argv[4], topic);
    if (mkdir_p(tdir) != 0) { perror("mkdir"); return 1; }
    signal(SIGPIPE, SIG_IGN);

    double t0 = now_sec();
    long long nfiles = -1, total_bytes = 0;
    unsigned long long ctrl_wire = 0;
    for (int a = 0; a < max_attempts && nfiles < 0; a++) {            /* control connection (never fault-injected) */
        int fd = connect_to(ip, port);
        if (fd < 0) { usleep(50000); continue; }
        char req[MAX_LINE_LEN], line[MAX_LINE_LEN];
        bufio_t *bio = malloc(sizeof *bio);
        bufio_init(bio, fd);
        snprintf(req, sizeof req, "GET %s PARALLEL %d\n", topic, nconn);
        if (send_all(fd, req, strlen(req)) == 0 && bufio_read_line(bio, line, sizeof line) >= 0) {
            if (strncmp(line, "ERR", 3) == 0) { fprintf(stderr, "Server: %s\n", line); return 1; }
            if (sscanf(line, "OK %lld %lld", &nfiles, &total_bytes) != 2) nfiles = -1;
        }
        ctrl_wire += bio->recv_bytes;
        close(fd);
        free(bio);
    }
    if (nfiles < 0) { fprintf(stderr, "could not reach server\n"); return 1; }

    session_t tot;
    int rc = run_parallel(ip, port, topic, tdir, argv[4], nconn, max_attempts, &tot);
    double dt = now_sec() - t0;
    int ok = rc == 0;
    if (ok && (long long)tot.useful != total_bytes)
        fprintf(stderr, "warning: delivered %llu useful bytes but server announced %lld\n", tot.useful, total_bytes);

    unsigned long long wire = tot.wire + ctrl_wire;
    unsigned long long useful = ok ? tot.useful : 0;
    printf("Case 2 Enhanced: %s, %d connection(s), %d TCP session(s) used (%d drop(s)), %.3f s\n",
           ok ? "COMPLETE" : "FAILED", nconn, tot.attempts, tot.faults, dt);
    printf("STATS,case=3,topic=%s,status=%s,conns=%d,attempts=%d,faults=%d,useful_bytes=%llu,payload_bytes=%llu,"
           "redundant_bytes=%llu,wire_bytes=%llu,overhead_bytes=%llu,seconds=%.6f,goodput_MBps=%.3f,wire_MBps=%.3f\n",
           topic, ok ? "ok" : "failed", nconn, tot.attempts, tot.faults, useful, tot.payload,
           tot.payload > useful ? tot.payload - useful : 0ULL, wire, wire > useful ? wire - useful : 0ULL, dt,
           dt > 0 && ok ? useful / dt / 1048576.0 : 0.0, dt > 0 ? wire / dt / 1048576.0 : 0.0);
    return ok ? 0 : 2;
}
