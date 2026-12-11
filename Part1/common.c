#include "common.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

void bufio_init(bufio_t *b, int fd) {
    b->fd = fd;
    b->start = 0;
    b->end = 0;
}

/* Pulls more bytes from the socket into the buffer, compacting/making
 * room first if needed. Returns 0 if at least one byte was read, -1 on
 * error or peer shutdown. */
static int bufio_fill(bufio_t *b) {
    if (b->start > 0) {
        if (b->start == b->end) {
            b->start = b->end = 0;
        } else if (b->end == BUFIO_SIZE) {
            memmove(b->buf, b->buf + b->start, b->end - b->start);
            b->end -= b->start;
            b->start = 0;
        }
    }
    if (b->end == BUFIO_SIZE) {
        /* A single line/header longer than BUFIO_SIZE - shouldn't happen
         * for our protocol, treat as an error rather than looping forever. */
        return -1;
    }
    ssize_t n;
    do {
        n = recv(b->fd, b->buf + b->end, BUFIO_SIZE - b->end, 0);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) return -1;
    b->end += (size_t)n;
    return 0;
}

ssize_t bufio_read_line(bufio_t *b, char *out, size_t out_size) {
    size_t len = 0;
    for (;;) {
        if (b->start >= b->end) {
            if (bufio_fill(b) < 0) return -1;
        }
        while (b->start < b->end) {
            char c = (char)b->buf[b->start++];
            if (c == '\n') {
                if (len > 0 && out[len - 1] == '\r') len--;
                if (len >= out_size) len = out_size - 1;
                out[len] = '\0';
                return (ssize_t)len;
            }
            if (len < out_size - 1) {
                out[len++] = c;
            }
        }
    }
}

int bufio_read_exact(bufio_t *b, void *out_, size_t n) {
    unsigned char *out = (unsigned char *)out_;
    size_t got = 0;
    while (got < n) {
        if (b->start < b->end) {
            size_t avail = b->end - b->start;
            size_t take = avail < (n - got) ? avail : (n - got);
            memcpy(out + got, b->buf + b->start, take);
            b->start += take;
            got += take;
        } else {
            if (bufio_fill(b) < 0) return -1;
        }
    }
    return 0;
}

int send_all(int fd, const void *buf_, size_t n) {
    const unsigned char *buf = (const unsigned char *)buf_;
    size_t sent = 0;
    while (sent < n) {
        ssize_t w = send(fd, buf + sent, n - sent, 0);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        sent += (size_t)w;
    }
    return 0;
}

int topic_name_matches(const char *dirname, const char *requested) {
    return strcasecmp(dirname, requested) == 0;
}

int resolve_topic_dir(const char *root, const char *topic, char *out_path,
                       size_t out_size) {
    DIR *d = opendir(root);
    if (!d) return -1;

    struct dirent *ent;
    int found = -1;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] == '.') continue;
        if (!topic_name_matches(ent->d_name, topic)) continue;

        struct stat st;
        char candidate[MAX_PATH_LEN + 512];
        snprintf(candidate, sizeof(candidate), "%s/%s", root, ent->d_name);
        if (stat(candidate, &st) == 0 && S_ISDIR(st.st_mode)) {
            snprintf(out_path, out_size, "%s", candidate);
            found = 0;
            break;
        }
    }
    closedir(d);
    return found;
}

long serve_topic_request(int client_fd, const char *topics_root,
                          const char *requested_topic) {
    char topic_path[MAX_PATH_LEN];
    if (resolve_topic_dir(topics_root, requested_topic, topic_path,
                           sizeof(topic_path)) != 0) {
        char msg[MAX_LINE_LEN];
        int len = snprintf(msg, sizeof(msg), "ERR TOPIC_NOT_FOUND %s\n",
                            requested_topic);
        send_all(client_fd, msg, (size_t)len);
        return -1;
    }

    DIR *d = opendir(topic_path);
    if (!d) {
        static const char msg[] = "ERR SERVER_ERROR\n";
        send_all(client_fd, msg, sizeof(msg) - 1);
        return -1;
    }

    /* First pass: count regular files so we can announce nfiles up front. */
    long nfiles = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] == '.') continue;
        char full[MAX_PATH_LEN + 512];
        snprintf(full, sizeof(full), "%s/%s", topic_path, ent->d_name);
        struct stat st;
        if (stat(full, &st) == 0 && S_ISREG(st.st_mode)) nfiles++;
    }
    rewinddir(d);

    char header[64];
    int hlen = snprintf(header, sizeof(header), "OK %ld\n", nfiles);
    if (send_all(client_fd, header, (size_t)hlen) != 0) {
        closedir(d);
        return -1;
    }

    long sent_bytes = 0;
    char iobuf[BUFIO_SIZE];
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] == '.') continue;

        char full[MAX_PATH_LEN + 512];
        snprintf(full, sizeof(full), "%s/%s", topic_path, ent->d_name);
        struct stat st;
        if (stat(full, &st) != 0 || !S_ISREG(st.st_mode)) continue;

        char fheader[MAX_LINE_LEN];
        int fhlen = snprintf(fheader, sizeof(fheader), "FILE %s %lld\n",
                              ent->d_name, (long long)st.st_size);
        if (send_all(client_fd, fheader, (size_t)fhlen) != 0) {
            closedir(d);
            return -1;
        }

        int fd = open(full, O_RDONLY);
        if (fd < 0) {
            closedir(d);
            return -1;
        }
        ssize_t r;
        while ((r = read(fd, iobuf, sizeof(iobuf))) > 0) {
            if (send_all(client_fd, iobuf, (size_t)r) != 0) {
                close(fd);
                closedir(d);
                return -1;
            }
            sent_bytes += r;
        }
        close(fd);
    }
    closedir(d);

    static const char end_msg[] = "END\n";
    send_all(client_fd, end_msg, sizeof(end_msg) - 1);
    return sent_bytes;
}
