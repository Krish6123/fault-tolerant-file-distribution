#include "common.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

/* ------------------------------------------------------------------ bufio */
void bufio_init(bufio_t *b, int fd) {
    b->fd = fd; b->start = b->end = 0; b->recv_bytes = 0;
}

static int bufio_fill(bufio_t *b) {
    if (b->start == b->end) b->start = b->end = 0;
    else if (b->end == BUFIO_SIZE) {
        memmove(b->buf, b->buf + b->start, b->end - b->start);
        b->end -= b->start; b->start = 0;
    }
    if (b->end == BUFIO_SIZE) return -1;
    ssize_t n;
    do { n = recv(b->fd, b->buf + b->end, BUFIO_SIZE - b->end, 0); } while (n < 0 && errno == EINTR);
    if (n <= 0) return -1;
    b->end += (size_t)n;
    b->recv_bytes += (unsigned long long)n;
    return 0;
}

ssize_t bufio_read_line(bufio_t *b, char *out, size_t out_size) {
    size_t len = 0;
    for (;;) {
        if (b->start >= b->end && bufio_fill(b) < 0) return -1;
        while (b->start < b->end) {
            char c = (char)b->buf[b->start++];
            if (c == '\n') {
                if (len > 0 && out[len - 1] == '\r') len--;
                out[len] = '\0';
                return (ssize_t)len;
            }
            if (len < out_size - 1) out[len++] = c;
        }
    }
}

ssize_t bufio_read_some(bufio_t *b, void *out, size_t max) {
    if (b->start >= b->end) {
        if (bufio_fill(b) < 0) return -1;      /* EOF and error both mean "connection lost" */
    }
    size_t avail = b->end - b->start, take = avail < max ? avail : max;
    memcpy(out, b->buf + b->start, take);
    b->start += take;
    return (ssize_t)take;
}

int send_all(int fd, const void *buf_, size_t n) {
    const unsigned char *buf = buf_;
    size_t sent = 0;
    while (sent < n) {
        ssize_t w = send(fd, buf + sent, n - sent, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        sent += (size_t)w;
    }
    return 0;
}

/* -------------------------------------------------------------- utilities */
double now_sec(void) {
    struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

int mkdir_p(const char *path) {
    char tmp[MAX_PATH_LEN];
    snprintf(tmp, sizeof tmp, "%s", path);
    size_t len = strlen(tmp);
    if (len == 0) return -1;
    if (tmp[len - 1] == '/') tmp[len - 1] = '\0';
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    return (mkdir(tmp, 0755) != 0 && errno != EEXIST) ? -1 : 0;
}

int connect_to(const char *ip, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &a.sin_addr) != 1 || connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int make_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); exit(1); }
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = INADDR_ANY;
    a.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) { perror("bind"); exit(1); }
    if (listen(fd, LISTEN_BACKLOG) < 0) { perror("listen"); exit(1); }
    return fd;
}

/* ------------------------------------------------------- threaded accept loop */
typedef struct { int fd; client_handler_t h; void *ctx; unsigned long id; } conn_t;
static sem_t g_slots;

static void *conn_thread(void *arg) {
    conn_t *c = arg;
    int one = 1;
    setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    c->h(c->fd, c->ctx, c->id);
    shutdown(c->fd, SHUT_RDWR);      /* also how an injected fault cuts the connection */
    close(c->fd);
    free(c);
    sem_post(&g_slots);
    return NULL;
}

void run_threaded_server(int lfd, int max_concurrent, client_handler_t h, void *ctx) {
    sem_init(&g_slots, 0, (unsigned int)max_concurrent);
    unsigned long next_id = 0;
    for (;;) {
        sem_wait(&g_slots);                       /* excess clients wait in the listen backlog */
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0) { sem_post(&g_slots); continue; }
        conn_t *c = malloc(sizeof *c);
        c->fd = cfd; c->h = h; c->ctx = ctx; c->id = next_id++;
        pthread_t tid;
        if (pthread_create(&tid, NULL, conn_thread, c) != 0) {
            close(cfd); free(c); sem_post(&g_slots); continue;
        }
        pthread_detach(tid);
    }
}

/* --------------------------------------------------------------- topics/files */
int resolve_topic_dir(const char *root, const char *topic, char *out, size_t out_size) {
    DIR *d = opendir(root);
    if (!d) return -1;
    struct dirent *e;
    int found = -1;
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] == '.' || strcasecmp(e->d_name, topic) != 0) continue;
        char cand[MAX_PATH_LEN + 512];
        struct stat st;
        snprintf(cand, sizeof cand, "%s/%s", root, e->d_name);
        if (stat(cand, &st) == 0 && S_ISDIR(st.st_mode)) {
            snprintf(out, out_size, "%s", cand);
            found = 0;
            break;
        }
    }
    closedir(d);
    return found;
}

static int not_hidden(const struct dirent *d) { return d->d_name[0] != '.'; }

int filelist_load(const char *topic_path, filelist_t *fl, int sorted) {
    struct dirent **ents = NULL;
    fl->names = NULL; fl->count = 0;
    int n = scandir(topic_path, &ents, not_hidden, sorted ? alphasort : NULL);
    if (n < 0) return -1;
    fl->names = calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
    for (int i = 0; i < n; i++) {
        char full[MAX_PATH_LEN + 512];
        struct stat st;
        snprintf(full, sizeof full, "%s/%s", topic_path, ents[i]->d_name);
        if (stat(full, &st) == 0 && S_ISREG(st.st_mode))
            fl->names[fl->count++] = strdup(ents[i]->d_name);
        free(ents[i]);
    }
    free(ents);
    return 0;
}

void filelist_free(filelist_t *fl) {
    for (int i = 0; i < fl->count; i++) free(fl->names[i]);
    free(fl->names);
    fl->names = NULL; fl->count = 0;
}

long long topic_total_bytes(const char *topic_path, const filelist_t *fl) {
    long long total = 0;
    for (int i = 0; i < fl->count; i++) {
        char full[MAX_PATH_LEN + 512];
        struct stat st;
        snprintf(full, sizeof full, "%s/%s", topic_path, fl->names[i]);
        if (stat(full, &st) == 0) total += st.st_size;
    }
    return total;
}

/* ------------------------------------------------------------ server transfer */
int send_line(int cfd, xfer_stats_t *st, const char *fmt, ...) {
    char line[MAX_LINE_LEN];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= sizeof line) return -1;
    if (send_all(cfd, line, (size_t)n) != 0) return -1;
    st->wire += (unsigned long long)n;
    return 0;
}

int send_file(int cfd, const char *topic_path, const char *topic, const char *name,
              long long offset, int resumed, fault_t *fi, xfer_stats_t *st) {
    char full[MAX_PATH_LEN + 512];
    snprintf(full, sizeof full, "%s/%s", topic_path, name);
    int fd = open(full, O_RDONLY);
    if (fd < 0) return -2;
    struct stat sb;
    if (fstat(fd, &sb) != 0 || !S_ISREG(sb.st_mode)) { close(fd); return -2; }
    long long size = sb.st_size;
    if (offset < 0 || offset > size) { close(fd); return -2; }   /* validate BEFORE sending anything */

    int rc = resumed ? send_line(cfd, st, "RESUMED %s %lld\n", name, size - offset)
                     : send_line(cfd, st, "FILE %s %lld\n", name, size);
    if (rc != 0 || (offset > 0 && lseek(fd, (off_t)offset, SEEK_SET) < 0)) { close(fd); return -1; }

    char buf[CHUNK_SIZE];
    long long pos = offset;
    while (pos < size) {
        size_t want = (size - pos) < CHUNK_SIZE ? (size_t)(size - pos) : CHUNK_SIZE;
        ssize_t r = read(fd, buf, want);
        if (r <= 0) { close(fd); return -1; }
        if (fault_should_fail(fi)) {          /* THE failure decision: once per chunk, before the write */
            printf("FAULT,topic=%s,file=%s,offset=%lld\n", topic, name, pos);
            fflush(stdout);
            close(fd);
            return 1;
        }
        if (send_all(cfd, buf, (size_t)r) != 0) { close(fd); return -1; }
        st->payload += (unsigned long long)r;
        st->wire += (unsigned long long)r;
        pos += r;
    }
    close(fd);
    return 0;
}

int serve_sequence(int cfd, const char *tpath, const char *topic, char **names, int count,
                   int resume_pos, long long resume_off, fault_t *fi, xfer_stats_t *st) {
    int rc, start = 0;
    if (resume_pos < 0) {
        if (send_line(cfd, st, "OK %d\n", count) != 0) return -1;
    } else {
        rc = send_file(cfd, tpath, topic, names[resume_pos], resume_off, 1, fi, st);
        if (rc == -2) { send_line(cfd, st, "ERR INVALID_CHECKPOINT\n"); return 3; }
        if (rc != 0) return rc;
        start = resume_pos + 1;
    }
    for (int i = start; i < count; i++) {
        rc = send_file(cfd, tpath, topic, names[i], 0, 0, fi, st);
        if (rc == -2) rc = -1;
        if (rc != 0) return rc;
    }
    return send_line(cfd, st, "END\n");
}
