/* Part II - Case 1 client: NO session management.
 *   ./client <server_ip> <server_port> <topic> <output_dir> [max_attempts]
 * On any dropped connection everything received so far is discarded (files are simply
 * overwritten) and the topic is requested again from the very beginning.            */
#include "common.h"

#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* returns 0 = topic complete, 1 = connection dropped (retry), -1 = fatal */
static int run_attempt(bufio_t *bio, const char *tdir, unsigned long long *payload, unsigned long long *useful) {
    char line[MAX_LINE_LEN], buf[CHUNK_SIZE];
    if (bufio_read_line(bio, line, sizeof line) < 0) return 1;
    long nfiles;
    if (strncmp(line, "ERR", 3) == 0 || sscanf(line, "OK %ld", &nfiles) != 1) {
        fprintf(stderr, "Server: %s\n", line);
        return -1;
    }
    for (long k = 0; k < nfiles; k++) {
        char name[256], path[MAX_PATH_LEN + 512];
        long long size;
        if (bufio_read_line(bio, line, sizeof line) < 0) return 1;
        if (sscanf(line, "FILE %255s %lld", name, &size) != 2 || strchr(name, '/') || size < 0) return -1;
        snprintf(path, sizeof path, "%s/%s", tdir, name);
        int out = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (out < 0) { perror("open"); return -1; }
        long long remaining = size;
        while (remaining > 0) {
            ssize_t n = bufio_read_some(bio, buf, remaining < CHUNK_SIZE ? (size_t)remaining : CHUNK_SIZE);
            if (n <= 0) { close(out); return 1; }
            if (write(out, buf, (size_t)n) != n) { perror("write"); close(out); return -1; }
            *payload += (unsigned long long)n;
            remaining -= n;
        }
        close(out);
        *useful += (unsigned long long)size;
    }
    if (bufio_read_line(bio, line, sizeof line) < 0 || strcmp(line, "END") != 0) return 1;
    return 0;
}

int main(int argc, char *argv[]) {
    if (argc < 5 || argc > 6) {
        fprintf(stderr, "Usage: %s <server_ip> <server_port> <topic> <output_dir> [max_attempts]\n", argv[0]);
        return 1;
    }
    const char *ip = argv[1], *topic = argv[3];
    int port = atoi(argv[2]);
    int max_attempts = argc == 6 ? atoi(argv[5]) : 100000;
    char tdir[MAX_PATH_LEN];
    snprintf(tdir, sizeof tdir, "%s/%s", argv[4], topic);
    if (mkdir_p(tdir) != 0) { perror("mkdir"); return 1; }
    signal(SIGPIPE, SIG_IGN);

    unsigned long long wire = 0, payload = 0, useful = 0;
    int attempts = 0, ok = 0;
    double t0 = now_sec();
    while (!ok && attempts < max_attempts) {
        attempts++;
        useful = 0;                              /* nothing is kept between attempts */
        int fd = connect_to(ip, port);
        if (fd < 0) { usleep(50000); continue; }
        bufio_t *bio = malloc(sizeof *bio);
        bufio_init(bio, fd);
        char req[MAX_LINE_LEN];
        snprintf(req, sizeof req, "GET %s\n", topic);
        int r = send_all(fd, req, strlen(req)) == 0 ? run_attempt(bio, tdir, &payload, &useful) : 1;
        wire += bio->recv_bytes;
        close(fd);
        free(bio);
        if (r < 0) return 1;
        ok = (r == 0);
    }
    double dt = now_sec() - t0;
    unsigned long long redundant = payload - (ok ? useful : 0);
    printf("Case 1: %s after %d attempt(s), %.3f s\n", ok ? "COMPLETE" : "GAVE UP", attempts, dt);
    printf("STATS,case=1,topic=%s,status=%s,attempts=%d,faults=%d,useful_bytes=%llu,payload_bytes=%llu,"
           "redundant_bytes=%llu,wire_bytes=%llu,overhead_bytes=%llu,seconds=%.6f,goodput_MBps=%.3f,wire_MBps=%.3f\n",
           topic, ok ? "ok" : "failed", attempts, ok ? attempts - 1 : attempts, ok ? useful : 0ULL, payload, redundant,
           wire, wire - (ok ? useful : 0), dt, dt > 0 && ok ? useful / dt / 1048576.0 : 0.0,
           dt > 0 ? wire / dt / 1048576.0 : 0.0);
    return ok ? 0 : 2;
}
