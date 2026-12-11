/* Part II - Case 1: multi-threaded server WITH fault injection, NO session management.
 *   ./server <port> <topics_root_dir> <failure_probability> [max_concurrent]
 * Wire format is identical to Part I.  Before every 64 KB chunk the serving thread
 * draws r in [0,1); if r < failure_probability the connection is cut (see send_file).
 * The server keeps no per-client state: a retried GET restarts from the first file. */
#include "common.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

typedef struct { const char *root; double p; } ctx_t;

static void handle(int fd, void *vctx, unsigned long id) {
    ctx_t *ctx = vctx;
    fault_t fi;
    fault_init(&fi, ctx->p, id);
    xfer_stats_t st = {0, 0};
    bufio_t bio;
    bufio_init(&bio, fd);

    char line[MAX_LINE_LEN], cmd[16], topic[256], tpath[MAX_PATH_LEN];
    if (bufio_read_line(&bio, line, sizeof line) < 0) return;
    if (sscanf(line, "%15s %255s", cmd, topic) != 2 || strcasecmp(cmd, "GET") != 0) {
        send_line(fd, &st, "ERR BAD_REQUEST\n");
        return;
    }
    if (resolve_topic_dir(ctx->root, topic, tpath, sizeof tpath) != 0) {
        send_line(fd, &st, "ERR TOPIC_NOT_FOUND %s\n", topic);
        return;
    }
    filelist_t fl;
    if (filelist_load(tpath, &fl, 0) != 0) { send_line(fd, &st, "ERR SERVER_ERROR\n"); return; }

    double t0 = now_sec();
    int rc = serve_sequence(fd, tpath, topic, fl.names, fl.count, -1, 0, &fi, &st);
    double dt = now_sec() - t0;
    printf("STATS,case=1,topic=%s,status=%s,payload=%llu,wire=%llu,seconds=%.6f,MBps=%.3f\n",
           topic, rc == 0 ? "ok" : rc == 1 ? "fault" : "error", st.payload, st.wire, dt,
           dt > 0 ? st.payload / dt / (1024.0 * 1024.0) : 0.0);
    fflush(stdout);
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
    printf("[server] case=1 port=%s root=%s failure_probability=%g max_concurrent=%d\n",
           argv[1], ctx.root, ctx.p, maxc);
    fflush(stdout);
    run_threaded_server(lfd, maxc, handle, &ctx);
    return 0;
}
