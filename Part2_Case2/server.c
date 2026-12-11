/* Part II - Case 2: multi-threaded server with fault injection AND session management.
 *   ./server <port> <topics_root_dir> <failure_probability> [max_concurrent]
 * Requests:  GET <topic>                                    -> OK <n>, FILE..., END
 *            RESUME <topic> <last_filename> <offset>        -> RESUMED <name> <remaining>, bytes,
 *                                                              FILE... (rest, sorted order), END
 *                                                           or ERR INVALID_CHECKPOINT
 * The server is stateless: a RESUME is validated against the file on disk (0 <= offset <= size)
 * and served from there.  Files are always sent in scandir+alphasort order so "what comes after
 * file X" is unambiguous for client and server.                                               */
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

    char line[MAX_LINE_LEN], tpath[MAX_PATH_LEN], *tok[8], *save = NULL;
    if (bufio_read_line(&bio, line, sizeof line) < 0) return;
    int nt = 0;
    for (char *t = strtok_r(line, " ", &save); t && nt < 8; t = strtok_r(NULL, " ", &save)) tok[nt++] = t;

    int is_get = nt == 2 && strcasecmp(tok[0], "GET") == 0;
    int is_resume = nt == 4 && strcasecmp(tok[0], "RESUME") == 0;
    if (!is_get && !is_resume) { send_line(fd, &st, "ERR BAD_REQUEST\n"); return; }
    const char *topic = tok[1];
    if (resolve_topic_dir(ctx->root, topic, tpath, sizeof tpath) != 0) {
        send_line(fd, &st, "ERR TOPIC_NOT_FOUND %s\n", topic);
        return;
    }
    filelist_t fl;
    if (filelist_load(tpath, &fl, 1) != 0) { send_line(fd, &st, "ERR SERVER_ERROR\n"); return; }

    int resume_pos = -1;
    long long off = 0;
    if (is_resume) {
        char *end;
        off = strtoll(tok[3], &end, 10);
        for (int i = 0; i < fl.count; i++)
            if (strcmp(fl.names[i], tok[2]) == 0) { resume_pos = i; break; }
        if (*end != '\0' || off < 0 || resume_pos < 0) {            /* unknown file / bad offset */
            send_line(fd, &st, "ERR INVALID_CHECKPOINT\n");
            printf("STATS,case=2,topic=%s,status=invalid_checkpoint,payload=0,wire=%llu,seconds=0,MBps=0\n", topic, st.wire);
            fflush(stdout);
            filelist_free(&fl);
            return;
        }
    }

    double t0 = now_sec();
    int rc = serve_sequence(fd, tpath, topic, fl.names, fl.count, resume_pos, off, &fi, &st);
    double dt = now_sec() - t0;
    printf("STATS,case=2,topic=%s,status=%s,payload=%llu,wire=%llu,seconds=%.6f,MBps=%.3f\n",
           topic, rc == 0 ? (is_resume ? "resumed_ok" : "ok") : rc == 1 ? "fault" : rc == 3 ? "invalid_checkpoint" : "error",
           st.payload, st.wire, dt, dt > 0 ? st.payload / dt / (1024.0 * 1024.0) : 0.0);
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
    printf("[server] case=2 port=%s root=%s failure_probability=%g max_concurrent=%d\n",
           argv[1], ctx.root, ctx.p, maxc);
    fflush(stdout);
    run_threaded_server(lfd, maxc, handle, &ctx);
    return 0;
}
