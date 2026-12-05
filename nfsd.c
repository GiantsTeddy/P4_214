// exec 3<>/dev/tcp/localhost/15000
 //timeout 0.5 cat <&3

#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define MAX_FIELD  4096
#define MAX_WRITE  (64UL << 20)
#define MAX_READ   (16UL << 20)
#define RECV_CHUNK 65536

struct file_entry {
    char *name;
    int readers;
    int writer;
    struct file_entry *next;
};

static const char *g_dir;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static struct file_entry *g_files;

static struct file_entry *entry_find(const char *name)
{
    for (struct file_entry *e = g_files; e; e = e->next)
        if (strcmp(e->name, name) == 0)
            return e;
    return NULL;
}

static struct file_entry *entry_get(const char *name)
{
    struct file_entry *e = entry_find(name);
    if (e) return e;
    e = calloc(1, sizeof *e);
    if (!e) return NULL;
    e->name = strdup(name);
    if (!e->name) { free(e); return NULL; }
    e->next = g_files;
    g_files = e;
    return e;
}

static void entry_release(struct file_entry *e, char mode)
{
    if (mode == 'W') e->writer = 0; else e->readers--;
    if (e->writer == 0 && e->readers == 0) {
        struct file_entry **pp = &g_files;
        while (*pp != e) pp = &(*pp)->next;
        *pp = e->next;
        free(e->name);
        free(e);
    }
}

struct open_file {
    unsigned long fd; //descriptor number chosen by the client
    char mode;
    int real; //OS descriptor
    struct file_entry *entry;
    struct open_file *next;
};

struct client {
    int sock;
    char *buf;
    size_t cap, off, len; //buffered bytes are buf[off .. len)
    int skipping; //discarding bytes up to the next '|'
    int dead; //send failed
    struct open_file *files;
};

static int write_all(int fd, const char *p, size_t n)
{
    while (n > 0) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

static void reply(struct client *c, const char *s)
{
    if (write_all(c->sock, s, strlen(s)) < 0) c->dead = 1;
}

static void reply_err(struct client *c, int code)
{
    char m[16];
    snprintf(m, sizeof m, "ER|%02d|", code);
    reply(c, m);
}

static void reply_tx(struct client *c, const char *data, size_t len)
{
    char hdr[48];
    int h = snprintf(hdr, sizeof hdr, "TX|%zu|", len);
    char *m = malloc((size_t)h + len + 1);
    if (!m) { reply_err(c, 0); return; }
    memcpy(m, hdr, (size_t)h);
    memcpy(m + h, data, len);
    m[h + len] = '|';
    if (write_all(c->sock, m, (size_t)h + len + 1) < 0) c->dead = 1;
    free(m);
}

static struct open_file *find_open(struct client *c, unsigned long fd)
{
    for (struct open_file *f = c->files; f; f = f->next)
        if (f->fd == fd) return f;
    return NULL;
}

static int parse_num(const char *s, size_t n, unsigned long *out)
{
    unsigned long v = 0;
    if (n == 0) return 0;
    for (size_t i = 0; i < n; i++) {
        if (s[i] < '0' || s[i] > '9') return 0;
        v = v * 10 + (unsigned long)(s[i] - '0');
        if (v > 0xFFFFFFFFUL) return 0;
    }
    *out = v;
    return 1;
}

static void do_list(struct client *c)
{
    size_t cap = 256, len = 0;
    char *out = malloc(cap);
    if (!out) { reply_err(c, 0); return; }

    pthread_mutex_lock(&g_lock);
    DIR *d = opendir(g_dir);
    if (!d) {
        pthread_mutex_unlock(&g_lock);
        free(out);
        reply_err(c, 10);
        return;
    }
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        if (!strcmp(de->d_name, ".") || !strcmp(de->d_name, "..")) continue;
        char path[4096];
        struct stat st;
        snprintf(path, sizeof path, "%s/%s", g_dir, de->d_name);
        if (stat(path, &st) < 0 || !S_ISREG(st.st_mode)) continue;
        struct file_entry *e = entry_find(de->d_name);
        char status = '-';
        if (e) status = e->writer ? 'w' : (e->readers > 0 ? 'r' : '-');
        size_t need = strlen(de->d_name) + 4; //include the null terminator
        if (len + need > cap) {
            while (len + need > cap) cap *= 2;
            char *n = realloc(out, cap);
            if (!n) { closedir(d); pthread_mutex_unlock(&g_lock); free(out); reply_err(c, 0); return; }
            out = n;
        }
        len += (size_t)sprintf(out + len, "%c %s\n", status, de->d_name);
    }
    closedir(d);
    pthread_mutex_unlock(&g_lock);
    reply_tx(c, out, len);
    free(out);
}

static void do_open(struct client *c, const char *mf, size_t mfl,
                    const char *ff, size_t ffl, const char *nf, size_t nfl)
{
    unsigned long fd;
    if (mfl != 1 || (mf[0] != 'R' && mf[0] != 'W') || !parse_num(ff, ffl, &fd)) {
        reply_err(c, 1); return;
    }
    if (nfl == 0 || nfl >= 1024 || memchr(nf, '/', nfl) || memchr(nf, 0, nfl) ||
        (nfl == 1 && nf[0] == '.') || (nfl == 2 && nf[0] == '.' && nf[1] == '.')) {
        reply_err(c, 1); return;
    }
    if (find_open(c, fd)) { reply_err(c, 1); return; }

    char name[1024], path[4096];
    memcpy(name, nf, nfl);
    name[nfl] = 0;
    snprintf(path, sizeof path, "%s/%s", g_dir, name);
    char mode = mf[0];

    int err = 0, real = -1;
    struct open_file *of = malloc(sizeof *of);
    if (!of) { reply_err(c, 0); return; }

    pthread_mutex_lock(&g_lock);
    struct file_entry *e = entry_find(name);
    int w = e ? e->writer : 0, r = e ? e->readers : 0;
    if (w) err = 14;
    else if (mode == 'W' && r) err = 13;

    if (!err) {
        int flags = (mode == 'R') ? O_RDONLY : (O_WRONLY | O_CREAT | O_TRUNC);
        real = open(path, flags, 0644);
        if (real < 0) {
            err = (errno == ENOENT) ? 11 : 10;
        } else {
            struct stat st;
            if (fstat(real, &st) < 0 || !S_ISREG(st.st_mode)) {
                close(real); real = -1; err = 10;
            }
        }
    }
    if (!err) {
        e = entry_get(name);
        if (!e) { close(real); err = 10; }
        else {
            if (mode == 'W') e->writer = 1; else e->readers++;
            of->fd = fd; of->mode = mode; of->real = real; of->entry = e;
            of->next = c->files;
            c->files = of;
        }
    }
    pthread_mutex_unlock(&g_lock);

    if (err) { free(of); reply_err(c, err); }
    else reply(c, "OK|");
}

static void do_close(struct client *c, const char *ff, size_t ffl)
{
    unsigned long fd;
    if (!parse_num(ff, ffl, &fd)) { reply_err(c, 1); return; }
    struct open_file **pp = &c->files;
    while (*pp && (*pp)->fd != fd) pp = &(*pp)->next;
    struct open_file *of = *pp;
    if (!of) { reply_err(c, 12); return; }
    *pp = of->next;
    close(of->real);
    pthread_mutex_lock(&g_lock);
    entry_release(of->entry, of->mode);
    pthread_mutex_unlock(&g_lock);
    free(of);
    reply(c, "OK|");
}

static void do_read(struct client *c, const char *ff, size_t ffl,
                    const char *nf, size_t nfl)
{
    unsigned long fd, req;
    if (!parse_num(ff, ffl, &fd) || !parse_num(nf, nfl, &req)) {
        reply_err(c, 1); return;
    }
    struct open_file *of = find_open(c, fd);
    if (!of || of->mode != 'R') { reply_err(c, 12); return; }
    size_t n = req > MAX_READ ? MAX_READ : req, got = 0;
    char *buf = malloc(n ? n : 1);
    if (!buf) { reply_err(c, 0); return; }
    while (got < n) {
        ssize_t r = read(of->real, buf + got, n - got);
        if (r < 0) {
            if (errno == EINTR) continue;
            free(buf); reply_err(c, 10); return;
        }
        if (r == 0) break;
        got += (size_t)r;
    }
    reply_tx(c, buf, got);
    free(buf);
}

static void do_write(struct client *c, const char *ff, size_t ffl,
                     const char *data, size_t len)
{
    unsigned long fd;
    if (!parse_num(ff, ffl, &fd)) { reply_err(c, 1); return; }
    struct open_file *of = find_open(c, fd);
    if (!of || of->mode != 'W') { reply_err(c, 12); return; }
    size_t done = 0;
    while (done < len) {
        ssize_t w = write(of->real, data + done, len - done);
        if (w < 0) {
            if (errno == EINTR) continue;
            reply_err(c, 10); return;
        }
        done += (size_t)w;
    }
    reply(c, "OK|");
}

/* ---------- message parsing ---------- */

static int get_fields(const char *p, size_t avail, int k,
                      const char *f[], size_t fl[], size_t *used)
{
    size_t pos = 0;
    for (int i = 0; i < k; i++) {
        size_t j = pos;
        while (j < avail && p[j] != '|') {
            if (j - pos > MAX_FIELD) return -1;
            j++;
        }
        if (j >= avail) return 0;
        f[i] = p + pos;
        fl[i] = j - pos;
        pos = j + 1;
    }
    *used = pos;
    return 1;
}

static long try_message(struct client *c, const char *p, size_t avail)
{
    if (avail < 3) return 0;
    if (p[2] != '|') return -1;
    const char *body = p + 3;
    size_t bavail = avail - 3;
    const char *f[3];
    size_t fl[3], used = 0;
    int nf;

    if (!memcmp(p, "LI", 2)) { do_list(c); return 3; }
    else if (!memcmp(p, "OP", 2)) nf = 3;
    else if (!memcmp(p, "CL", 2)) nf = 1;
    else if (!memcmp(p, "RE", 2)) nf = 2;
    else if (!memcmp(p, "WR", 2)) nf = 2;
    else return -1;

    int g = get_fields(body, bavail, nf, f, fl, &used);
    if (g < 0) return -1;
    if (g == 0) return 0;

    if (!memcmp(p, "OP", 2)) {
        do_open(c, f[0], fl[0], f[1], fl[1], f[2], fl[2]);
    } else if (!memcmp(p, "CL", 2)) {
        do_close(c, f[0], fl[0]);
    } else if (!memcmp(p, "RE", 2)) {
        do_read(c, f[0], fl[0], f[1], fl[1]);
    } else {
        unsigned long len;
        if (!parse_num(f[1], fl[1], &len) || len > MAX_WRITE) return -1;
        if (bavail < used + len + 1) return 0;
        const char *data = body + used;
        if (data[len] != '|') {
            reply_err(c, 1);
            c->skipping = 1;
            return (long)(3 + used + len);
        }
        do_write(c, f[0], fl[0], data, len);
        return (long)(3 + used + len + 1);
    }
    return (long)(3 + used);
}

/* ---------- connection thread ---------- */

static void *client_thread(void *arg)
{
    struct client *c = arg;
    c->cap = 8192;
    c->buf = malloc(c->cap);
    if (!c->buf) goto done;

    for (;;) {
        while (c->len > c->off && !c->dead) {
            if (c->skipping) {
                char *bar = memchr(c->buf + c->off, '|', c->len - c->off);
                if (!bar) { c->off = c->len; break; }
                c->off = (size_t)(bar - c->buf) + 1;
                c->skipping = 0;
                continue;
            }
            long r = try_message(c, c->buf + c->off, c->len - c->off);
            if (r == 0) break;
            if (r < 0) { reply_err(c, 1); c->dead = 1; break; }
            c->off += (size_t)r;
        }
        if (c->dead) break;

        if (c->off > 0) {
            memmove(c->buf, c->buf + c->off, c->len - c->off);
            c->len -= c->off;
            c->off = 0;
        }
        if (c->cap - c->len < RECV_CHUNK) {
            size_t ncap = c->cap * 2;
            while (ncap - c->len < RECV_CHUNK) ncap *= 2;
            char *nb = realloc(c->buf, ncap);
            if (!nb) break;
            c->buf = nb;
            c->cap = ncap;
        }
        ssize_t n = recv(c->sock, c->buf + c->len, c->cap - c->len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n == 0 && c->len > 0) reply_err(c, 1); //EOF with an incomplete message
        if (n <= 0) break;
        c->len += (size_t)n;
    }

done:
    while (c->files) {
        struct open_file *of = c->files;
        c->files = of->next;
        close(of->real);
        pthread_mutex_lock(&g_lock);
        entry_release(of->entry, of->mode);
        pthread_mutex_unlock(&g_lock);
        free(of);
    }
    close(c->sock);
    free(c->buf);
    free(c);
    return NULL;
}

/* ---------- main ---------- */

static int make_listener(int port)
{
    int s = socket(AF_INET6, SOCK_STREAM, 0);
    if (s >= 0) {
        int on = 1, off = 0;
        setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
        setsockopt(s, IPPROTO_IPV6, IPV6_V6ONLY, &off, sizeof off);
        struct sockaddr_in6 a6;
        memset(&a6, 0, sizeof a6);
        a6.sin6_family = AF_INET6;
        a6.sin6_addr = in6addr_any;
        a6.sin6_port = htons((uint16_t)port);
        if (bind(s, (struct sockaddr *)&a6, sizeof a6) == 0 && listen(s, 128) == 0)
            return s;
        close(s);
    }
    s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) return -1;
    int on = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
    struct sockaddr_in a4;
    memset(&a4, 0, sizeof a4);
    a4.sin_family = AF_INET;
    a4.sin_addr.s_addr = htonl(INADDR_ANY);
    a4.sin_port = htons((uint16_t)port);
    if (bind(s, (struct sockaddr *)&a4, sizeof a4) < 0 || listen(s, 128) < 0) {
        close(s);
        return -1;
    }
    return s;
}

int main(int argc, char **argv)
{
    if (argc != 3) {
        fprintf(stderr, "usage: %s port directory\n", argv[0]);
        return 1;
    }
    char *end;
    long port = strtol(argv[1], &end, 10);
    if (*end || port < 1 || port > 65535) {
        fprintf(stderr, "invalid port: %s\n", argv[1]);
        return 1;
    }
    struct stat st;
    if (stat(argv[2], &st) < 0 || !S_ISDIR(st.st_mode)) {
        fprintf(stderr, "not a directory: %s\n", argv[2]);
        return 1;
    }
    g_dir = argv[2];

    signal(SIGPIPE, SIG_IGN);
    int ls = make_listener((int)port);
    if (ls < 0) { perror("listen"); return 1; }

    for (;;) {
        int s = accept(ls, NULL, NULL);
        if (s < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            continue;
        }
        struct client *c = calloc(1, sizeof *c);
        if (!c) { close(s); continue; }
        c->sock = s;
        pthread_t t;
        if (pthread_create(&t, NULL, client_thread, c) != 0) {
            close(s);
            free(c);
            continue;
        }
        pthread_detach(t);
    }
}
