/* Part II - Case 2 Enhanced: Case 2 + parallel TCP connections (blocking sockets).
 *   ./server <port> <topics_root_dir> <failure_probability> [max_concurrent]
 * Requests:
 *   GET <topic> PARALLEL <N>                   -> OK <nfiles> <total_bytes>   (control connection)
 *   STREAM <topic> <i> <N>                     -> OK <n_i>, FILE..., END      (data connection i of N)
 *   RESUME <topic> <i> <N> <file> <offset>     -> RESUMED ... / ERR INVALID_CHECKPOINT
 *   GET <topic> / RESUME <topic> <file> <off>  -> plain Case 2 behaviour (i=0, N=1)
 * Connection i serves the files whose position in the sorted listing is congruent to i mod N,
 * so client and server derive the split independently from (topic, i, N).                  */
#include "common.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#define MAX_CONN 256

typedef struct { const char *root; double p; } ctx_t;

static const char *status_str(int rc, int resumed) {
    return rc == 0 ? (resumed ? "resumed_ok" : "ok") : rc == 1 ? "fault" : rc == 3 ? "invalid_checkpoint" : "error";
}

static void handle(int fd, void *vctx, unsigned long id) {
    ctx_t *ctx = vctx;
    fault_t fi;
    fault_init(&fi, ctx->p, id);
    xfer_stats_t st = {0, 0};
    bufio_t bio;
    bufio_init(&bio, fd);

    char line[MAX_LINE_LEN], tpath[MAX_PATH_LEN], *tok[8], *save = NULL;
    if (bufio_read_line(&bio, line, sizeof line) < 0) return;
    int nt = 0;
    for (char *t = strtok_r(line, " ", &save); t && nt < 8; t = strtok_r(NULL, " ", &save)) tok[nt++] = t;

    enum { CTRL, STREAM, RESUME, BAD } kind = BAD;
    int ci = 0, cn = 1;
    const char *rname = NULL, *roff = NULL;
    if (nt == 4 && !strcasecmp(tok[0], "GET") && !strcasecmp(tok[2], "PARALLEL")) { kind = CTRL; cn = atoi(tok[3]); }
    else if (nt == 4 && !strcasecmp(tok[0], "STREAM")) { kind = STREAM; ci = atoi(tok[2]); cn = atoi(tok[3]); }
    else if (nt == 6 && !strcasecmp(tok[0], "RESUME")) { kind = RESUME; ci = atoi(tok[2]); cn = atoi(tok[3]); rname = tok[4]; roff = tok[5]; }
    else if (nt == 2 && !strcasecmp(tok[0], "GET")) kind = STREAM;                                   /* plain Case 2 */
    else if (nt == 4 && !strcasecmp(tok[0], "RESUME")) { kind = RESUME; rname = tok[2]; roff = tok[3]; }
    if (kind == BAD || cn < 1 || cn > MAX_CONN || ci < 0 || ci >= cn) { send_line(fd, &st, "ERR BAD_REQUEST\n"); return; }

    const char *topic = tok[1];
    if (resolve_topic_dir(ctx->root, topic, tpath, sizeof tpath) != 0) {
        send_line(fd, &st, "ERR TOPIC_NOT_FOUND %s\n", topic);
        return;
    }
    filelist_t fl;
    if (filelist_load(tpath, &fl, 1) != 0) { send_line(fd, &st, "ERR SERVER_ERROR\n"); return; }

    if (kind == CTRL) {                                       /* control connection: no file data */
        send_line(fd, &st, "OK %d %lld\n", fl.count, topic_total_bytes(tpath, &fl));
        filelist_free(&fl);
        return;
    }

    char **sub = calloc((size_t)(fl.count > 0 ? fl.count : 1), sizeof(char *));
    int n = 0;
    for (int k = ci; k < fl.count; k += cn) sub[n++] = fl.names[k];        /* round robin by index */

    int resume_pos = -1, bad = 0;
    long long off = 0;
    if (kind == RESUME) {
        char *end;
        off = strtoll(roff, &end, 10);
        for (int k = 0; k < n; k++) if (strcmp(sub[k], rname) == 0) { resume_pos = k; break; }
        bad = (*end != '\0' || off < 0 || resume_pos < 0);
    }

    double t0 = now_sec();
    int rc = 3;
    if (bad) send_line(fd, &st, "ERR INVALID_CHECKPOINT\n");
    else     rc = serve_sequence(fd, tpath, topic, sub, n, resume_pos, off, &fi, &st);
    double dt = now_sec() - t0;
    printf("STATS,case=3,topic=%s,conn=%d/%d,status=%s,payload=%llu,wire=%llu,seconds=%.6f,MBps=%.3f\n",
           topic, ci, cn, status_str(rc, kind == RESUME), st.payload, st.wire, dt,
           dt > 0 ? st.payload / dt / (1024.0 * 1024.0) : 0.0);
    fflush(stdout);
    free(sub);
    filelist_free(&fl);
}

int main(int argc, char *argv[]) {
    if (argc < 4 || argc > 5) {
        fprintf(stderr, "Usage: %s <port> <topics_root_dir> <failure_probability> [max_concurrent]\n", argv[0]);
        return 1;
    }
    ctx_t ctx = { argv[2], atof(argv[3]) };
    if (ctx.p < 0.0 || ctx.p > 1.0) { fprintf(stderr, "failure_probability must be in [0,1]\n"); return 1; }
    int maxc = argc == 5 ? atoi(argv[4]) : DEFAULT_MAX_CONCURRENT;
    if (maxc < 1) maxc = DEFAULT_MAX_CONCURRENT;
    signal(SIGPIPE, SIG_IGN);
    int lfd = make_listen_socket(atoi(argv[1]));
    printf("[server] case=2-enhanced port=%s root=%s failure_probability=%g max_concurrent=%d\n",
           argv[1], ctx.root, ctx.p, maxc);
    fflush(stdout);
    run_threaded_server(lfd, maxc, handle, &ctx);
    return 0;
}
