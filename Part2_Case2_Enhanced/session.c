#include "session.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>

#define MIRROR_REC 1024

/* ------------------------------------------------------------- checkpoint */
void ck_clear(checkpoint_t *ck) { ck->valid = 0; ck->name[0] = '\0'; ck->offset = 0; }

int ck_save(const char *path, const char *topic, const checkpoint_t *ck) {
    if (!path[0]) return 0;
    char rec[MIRROR_REC];
    memset(rec, 0, sizeof rec);
    snprintf(rec, sizeof rec, "FTFS1\n%s\n%s\n%lld\nEND\n", topic, ck->name, ck->offset);
    int fd = open(path, O_WRONLY | O_CREAT, 0644);
    if (fd < 0) return -1;
    int rc = pwrite(fd, rec, sizeof rec, 0) == (ssize_t)sizeof rec ? 0 : -1;
    close(fd);
    return rc;
}

int ck_load(const char *path, const char *topic, checkpoint_t *ck) {
    char rec[MIRROR_REC + 1], t[256], n[256];
    long long off;
    ck_clear(ck);
    if (!path[0]) return -1;
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    ssize_t r = read(fd, rec, MIRROR_REC);
    close(fd);
    if (r <= 0) return -1;
    rec[r] = '\0';
    if (sscanf(rec, "FTFS1 %255s %255s %lld END", t, n, &off) != 3 || strcasecmp(t, topic) != 0 || off < 0)
        return -1;
    snprintf(ck->name, sizeof ck->name, "%s", n);
    ck->offset = off;
    ck->valid = 1;
    return 0;
}

void ck_remove(const char *path) { if (path[0]) unlink(path); }

/* ---------------------------------------------------------------- session */
void session_init(session_t *s, const char *ip, int port, const char *topic, const char *topic_dir,
                  const char *outdir, int enhanced, int conn, int nconn, int max_attempts) {
    memset(s, 0, sizeof *s);
    s->ip = ip; s->port = port; s->topic = topic; s->topic_dir = topic_dir;
    s->enhanced = enhanced; s->conn = conn; s->nconn = nconn; s->max_attempts = max_attempts;
    if (enhanced) snprintf(s->mirror_path, sizeof s->mirror_path, "%s/.%s.session.%d", outdir, topic, conn);
    else          snprintf(s->mirror_path, sizeof s->mirror_path, "%s/.%s.session", outdir, topic);
    ck_clear(&s->ck);
}

static int write_full(int fd, const char *p, size_t n, long long off) {
    while (n > 0) {
        ssize_t w = pwrite(fd, p, n, (off_t)off);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        p += w; n -= (size_t)w; off += w;
    }
    return 0;
}

/* Receive `remaining` payload bytes into fd at s->ck.offset.  The in-memory checkpoint is
 * advanced after every write; the on-disk mirror is refreshed every 64 KB.
 * 0 = done, 1 = connection lost, -1 = local error. */
static int recv_payload(session_t *s, bufio_t *bio, int fd, long long remaining) {
    char buf[CHUNK_SIZE];
    long long last_saved = s->ck.offset;
    while (remaining > 0) {
        ssize_t n = bufio_read_some(bio, buf, remaining < CHUNK_SIZE ? (size_t)remaining : CHUNK_SIZE);
        if (n <= 0) return 1;
        if (write_full(fd, buf, (size_t)n, s->ck.offset) != 0) return -1;
        s->ck.offset += n; s->payload += (unsigned long long)n; remaining -= n;
        if (s->ck.offset - last_saved >= CHUNK_SIZE) { ck_save(s->mirror_path, s->topic, &s->ck); last_saved = s->ck.offset; }
    }
    return 0;
}

static int receive_entries(session_t *s, bufio_t *bio) {
    char line[MAX_LINE_LEN], name[256], path[MAX_PATH_LEN + 512];
    for (;;) {
        if (bufio_read_line(bio, line, sizeof line) < 0) return 1;
        if (strcmp(line, "END") == 0) return 0;
        long long size;
        if (sscanf(line, "FILE %255s %lld", name, &size) != 2 || strchr(name, '/') || size < 0) return -1;
        snprintf(s->ck.name, sizeof s->ck.name, "%s", name);
        s->ck.offset = 0; s->ck.valid = 1;                       /* checkpoint = (new file, 0) */
        snprintf(path, sizeof path, "%s/%s", s->topic_dir, name);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) { perror("open"); return -1; }
        int r = recv_payload(s, bio, fd, size);
        close(fd);
        if (r != 0) return r;
        s->useful += (unsigned long long)size;
        ck_save(s->mirror_path, s->topic, &s->ck);               /* (file, size): file complete */
    }
}

/* One connection.  0 = END reached, 1 = dropped, 2 = checkpoint rejected (restart),
 * 3 = could not connect, -1 = fatal. */
static int run_connection(session_t *s) {
    int fd = connect_to(s->ip, s->port);
    if (fd < 0) return 3;
    bufio_t *bio = malloc(sizeof *bio);
    bufio_init(bio, fd);

    char req[MAX_LINE_LEN], line[MAX_LINE_LEN];
    int resuming = s->ck.valid;
    if (s->enhanced) {
        if (resuming) snprintf(req, sizeof req, "RESUME %s %d %d %s %lld\n", s->topic, s->conn, s->nconn, s->ck.name, s->ck.offset);
        else          snprintf(req, sizeof req, "STREAM %s %d %d\n", s->topic, s->conn, s->nconn);
    } else {
        if (resuming) snprintf(req, sizeof req, "RESUME %s %s %lld\n", s->topic, s->ck.name, s->ck.offset);
        else          snprintf(req, sizeof req, "GET %s\n", s->topic);
    }

    int r;
    if (send_all(fd, req, strlen(req)) != 0 || bufio_read_line(bio, line, sizeof line) < 0) {
        r = 1;
    } else if (strncmp(line, "ERR INVALID_CHECKPOINT", 22) == 0) {
        ck_clear(&s->ck); ck_remove(s->mirror_path);
        s->useful = 0;                                           /* fresh GET re-delivers everything */
        r = 2;
    } else if (strncmp(line, "ERR", 3) == 0) {
        fprintf(stderr, "Server: %s\n", line);
        r = -1;
    } else if (resuming) {
        char name[256];
        long long remaining;
        if (sscanf(line, "RESUMED %255s %lld", name, &remaining) != 2 || strcmp(name, s->ck.name) != 0 || remaining < 0) {
            r = -1;
        } else {
            char path[MAX_PATH_LEN + 512];
            snprintf(path, sizeof path, "%s/%s", s->topic_dir, name);
            int ffd = open(path, O_WRONLY | O_CREAT, 0644);
            if (ffd < 0 || ftruncate(ffd, (off_t)s->ck.offset) != 0) { perror("open/ftruncate"); r = -1; }
            else {
                long long total = s->ck.offset + remaining;
                r = recv_payload(s, bio, ffd, remaining);        /* only the missing tail is requested */
                if (r == 0) { s->useful += (unsigned long long)total; ck_save(s->mirror_path, s->topic, &s->ck); }
            }
            if (ffd >= 0) close(ffd);
            if (r == 0) r = receive_entries(s, bio);
        }
    } else {
        long n;
        r = sscanf(line, "OK %ld", &n) == 1 ? receive_entries(s, bio) : -1;
    }
    s->wire += bio->recv_bytes;
    close(fd);
    free(bio);
    return r;
}

int session_run(session_t *s) {
    /* resume across a client restart: reload the on-disk mirror if the partial file is still there */
    if (ck_load(s->mirror_path, s->topic, &s->ck) == 0) {
        char path[MAX_PATH_LEN + 512];
        struct stat st;
        snprintf(path, sizeof path, "%s/%s", s->topic_dir, s->ck.name);
        if (stat(path, &st) == 0 && st.st_size >= s->ck.offset) {
            fprintf(stderr, "[session %d] resuming from previous run: %s @ %lld\n", s->conn, s->ck.name, s->ck.offset);
            s->payload += (unsigned long long)s->ck.offset;   /* prefix already on disk counts as received */
        } else
            ck_clear(&s->ck);
    }
    while (s->attempts < s->max_attempts) {
        s->attempts++;
        int r = run_connection(s);
        if (r == 0) { ck_remove(s->mirror_path); s->status = 0; return 0; }   /* END read: checkpoint cleared */
        if (r < 0)  { s->status = -1; return -1; }
        if (r == 1) s->faults++;
        if (r == 3) usleep(50000);
    }
    s->status = 1;
    return 1;
}
