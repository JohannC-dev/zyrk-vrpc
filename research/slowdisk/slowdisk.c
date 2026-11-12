// Slow-disk simulation and blocking-read counter (LD_PRELOAD, measurement only).
//
//   cc -O2 -shared -fPIC -o slowdisk.so research/slowdisk/slowdisk.c -lpthread
//   SLOWDISK_DELAY_US=5000 LD_PRELOAD=$PWD/slowdisk.so BIN ARGS...
//
// Every positional read of a regular file (`pread`, `pread64`, `preadv`,
// `preadv2` without `RWF_NOWAIT`; SQLite and Rust's `read_exact_at` included)
// is first tried from the page cache (`preadv2(RWF_NOWAIT)`). When the cache
// does not hold it all, the read is a *blocking read*: it is counted, waits
// SLOWDISK_DELAY_US (default 0) and is then served normally.
// `posix_fadvise(WILLNEED)` is delayed by the same time on a helper thread
// (the readahead lands after one disk latency, as on a slow device), unless
// SLOWDISK_FADVISE_NOW=1.
//
// At exit, to stderr (or SLOWDISK_OUT): blocking reads by file kind, and by
// how many blocking reads were in flight in the process when each started
// (1 = issued one at a time). SLOWDISK_TRACE=1 also prints each blocking
// read (kind, offset, length, in flight) as it starts.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#define LEVELS 17
#define KINDS 7
static const char *kind_names[KINDS] = {"index.sqlite", "blocks", "sigs.bin", "wallets.t2",
                                        "addrs.bin",    "order",  "other"};
static atomic_long by_level[LEVELS];
static atomic_long by_kind[KINDS];
static atomic_long bytes_blocking;
static atomic_long nowait_hits;
static atomic_long fadvise_calls;
static atomic_int in_flight;
static long delay_us = -1;
static int fadvise_now;
static int trace;

typedef ssize_t (*pread_fn)(int, void *, size_t, off_t);
typedef ssize_t (*preadv_fn)(int, const struct iovec *, int, off_t);
typedef ssize_t (*preadv2_fn)(int, const struct iovec *, int, off_t, int);
typedef int (*fadvise_fn)(int, off_t, off_t, int);
static pread_fn real_pread, real_pread64;
static preadv_fn real_preadv;
static preadv2_fn real_preadv2;
static fadvise_fn real_fadvise, real_fadvise64;

static void init(void) {
    if (delay_us >= 0) return;
    real_pread = (pread_fn)dlsym(RTLD_NEXT, "pread");
    real_pread64 = (pread_fn)dlsym(RTLD_NEXT, "pread64");
    real_preadv = (preadv_fn)dlsym(RTLD_NEXT, "preadv");
    real_preadv2 = (preadv2_fn)dlsym(RTLD_NEXT, "preadv2");
    real_fadvise = (fadvise_fn)dlsym(RTLD_NEXT, "posix_fadvise");
    real_fadvise64 = (fadvise_fn)dlsym(RTLD_NEXT, "posix_fadvise64");
    const char *d = getenv("SLOWDISK_DELAY_US");
    const char *f = getenv("SLOWDISK_FADVISE_NOW");
    fadvise_now = f && *f == '1';
    const char *t = getenv("SLOWDISK_TRACE");
    trace = t && *t == '1';
    delay_us = d ? atol(d) : 0;
}

static int kind_of(int fd) {
    char link[64], path[512];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return KINDS - 1;
    path[n] = 0;
    const char *base = strrchr(path, '/');
    base = base ? base + 1 : path;
    if (strstr(base, "index.sqlite")) return 0;
    if (!strncmp(base, "blocks", 6)) return 1;
    if (!strcmp(base, "sigs.bin")) return 2;
    if (!strcmp(base, "wallets.t2")) return 3;
    if (!strcmp(base, "addrs.bin")) return 4;
    if (strstr(base, "order")) return 5;
    return KINDS - 1;
}

static void sleep_us(long us) {
    if (us <= 0) return;
    struct timespec t = {us / 1000000, (us % 1000000) * 1000};
    while (nanosleep(&t, &t) && errno == EINTR) {
    }
}

static size_t iov_total(const struct iovec *iov, int n) {
    size_t s = 0;
    for (int i = 0; i < n; i++) s += iov[i].iov_len;
    return s;
}

// Bytes of `iov` the page cache serves at `off` without waiting; -1 when the
// descriptor does not support RWF_NOWAIT (not simulated).
static ssize_t cached(int fd, const struct iovec *iov, int n, off_t off) {
    ssize_t r = real_preadv2(fd, iov, n, off, RWF_NOWAIT);
    if (r < 0) return (errno == EAGAIN) ? 0 : -1;
    return r;
}

// Called before a blocking read of `want` bytes at `off` of which `got` came
// from the cache: whether it is a miss to delay (not one ending at EOF).
static int miss(int fd, off_t off, ssize_t got, size_t want) {
    if (got < 0 || (size_t)got >= want) return 0;
    struct stat st;
    if (fstat(fd, &st) || !S_ISREG(st.st_mode)) return 0;
    if (off + got >= st.st_size) return 0;
    return 1;
}

static void blocking_begin(int fd, off_t off, size_t bytes) {
    int level = atomic_fetch_add(&in_flight, 1) + 1;
    atomic_fetch_add(&by_level[level < LEVELS ? level : LEVELS - 1], 1);
    int kind = kind_of(fd);
    atomic_fetch_add(&by_kind[kind], 1);
    if (trace) {
        char link[64], path[512] = "?";
        snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
        ssize_t n = readlink(link, path, sizeof path - 1);
        if (n > 0) path[n] = 0;
        fprintf(stderr, "SLOWDISK_TRACE %s %ld %zu %d %s\n", kind_names[kind], (long)off, bytes, level, path);
    }
    atomic_fetch_add(&bytes_blocking, (long)bytes);
    sleep_us(delay_us);
}
static void blocking_end(void) { atomic_fetch_sub(&in_flight, 1); }

static ssize_t sim(int fd, const struct iovec *iov, int n, off_t off,
                   ssize_t (*real)(int, const struct iovec *, int, off_t, void *), void *ctx) {
    init();
    size_t want = iov_total(iov, n);
    ssize_t got = cached(fd, iov, n, off);
    if (got >= 0 && (size_t)got == want) {
        atomic_fetch_add(&nowait_hits, 1);
        return got;
    }
    if (!miss(fd, off, got, want)) return real(fd, iov, n, off, ctx);
    blocking_begin(fd, off + got, want - got);
    ssize_t r = real(fd, iov, n, off, ctx);
    blocking_end();
    return r;
}

static ssize_t via_pread(int fd, const struct iovec *iov, int n, off_t off, void *ctx) {
    (void)n;
    return ((pread_fn)ctx)(fd, iov[0].iov_base, iov[0].iov_len, off);
}
static ssize_t via_preadv(int fd, const struct iovec *iov, int n, off_t off, void *ctx) {
    (void)ctx;
    return real_preadv(fd, iov, n, off);
}
struct v2 {
    int flags;
};
static ssize_t via_preadv2(int fd, const struct iovec *iov, int n, off_t off, void *ctx) {
    return real_preadv2(fd, iov, n, off, ((struct v2 *)ctx)->flags);
}

ssize_t pread(int fd, void *buf, size_t count, off_t off) {
    init();
    struct iovec iov = {buf, count};
    return sim(fd, &iov, 1, off, via_pread, (void *)real_pread);
}
ssize_t pread64(int fd, void *buf, size_t count, off_t off) {
    init();
    struct iovec iov = {buf, count};
    return sim(fd, &iov, 1, off, via_pread, (void *)real_pread64);
}
ssize_t preadv(int fd, const struct iovec *iov, int n, off_t off) {
    init();
    return sim(fd, iov, n, off, via_preadv, NULL);
}
ssize_t preadv2(int fd, const struct iovec *iov, int n, off_t off, int flags) {
    init();
    if (flags & RWF_NOWAIT) {
        ssize_t r = real_preadv2(fd, iov, n, off, flags);
        if (r > 0 && (size_t)r == iov_total(iov, n)) atomic_fetch_add(&nowait_hits, 1);
        return r;
    }
    struct v2 c = {flags};
    return sim(fd, iov, n, off, via_preadv2, &c);
}

// Delayed WILLNEED: the readahead is issued one disk latency later.
struct hint {
    int fd;
    off_t off, len;
    struct timespec due;
    struct hint *next;
};
static pthread_mutex_t hints_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t hints_cv = PTHREAD_COND_INITIALIZER;
static struct hint *hints_head, *hints_tail;
static pthread_once_t hints_once = PTHREAD_ONCE_INIT;

static void *hints_thread(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&hints_mu);
        while (!hints_head) pthread_cond_wait(&hints_cv, &hints_mu);
        struct hint *h = hints_head;
        hints_head = h->next;
        if (!hints_head) hints_tail = NULL;
        pthread_mutex_unlock(&hints_mu);
        while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &h->due, NULL) == EINTR) {
        }
        real_fadvise(h->fd, h->off, h->len, POSIX_FADV_WILLNEED);
        close(h->fd);
        free(h);
    }
    return NULL;
}
static void hints_start(void) {
    pthread_t t;
    pthread_create(&t, NULL, hints_thread, NULL);
    pthread_detach(t);
}

static int fadvise(fadvise_fn real, int fd, off_t off, off_t len, int advice) {
    init();
    if (advice != POSIX_FADV_WILLNEED) return real(fd, off, len, advice);
    atomic_fetch_add(&fadvise_calls, 1);
    if (fadvise_now || delay_us <= 0) return real(fd, off, len, advice);
    struct hint *h = malloc(sizeof *h);
    if (!h) return 0;
    h->fd = dup(fd);
    if (h->fd < 0) {
        free(h);
        return 0;
    }
    h->off = off;
    h->len = len;
    h->next = NULL;
    clock_gettime(CLOCK_MONOTONIC, &h->due);
    h->due.tv_nsec += (delay_us % 1000000) * 1000;
    h->due.tv_sec += delay_us / 1000000 + h->due.tv_nsec / 1000000000;
    h->due.tv_nsec %= 1000000000;
    pthread_once(&hints_once, hints_start);
    pthread_mutex_lock(&hints_mu);
    if (hints_tail) hints_tail->next = h;
    else hints_head = h;
    hints_tail = h;
    pthread_cond_signal(&hints_cv);
    pthread_mutex_unlock(&hints_mu);
    return 0;
}
int posix_fadvise(int fd, off_t off, off_t len, int advice) {
    init();
    return fadvise(real_fadvise, fd, off, len, advice);
}
int posix_fadvise64(int fd, off_t off, off_t len, int advice) {
    init();
    return fadvise(real_fadvise64 ? real_fadvise64 : real_fadvise, fd, off, len, advice);
}

__attribute__((destructor)) static void report(void) {
    long total = 0;
    for (int i = 0; i < LEVELS; i++) total += by_level[i];
    if (!total && !nowait_hits) return;
    const char *out = getenv("SLOWDISK_OUT");
    FILE *f = out ? fopen(out, "a") : stderr;
    if (!f) return;
    fprintf(f, "SLOWDISK blocking=%ld blocking_bytes=%ld cache_hits=%ld willneed=%ld delay_us=%ld\n",
            total, (long)bytes_blocking, (long)nowait_hits, (long)fadvise_calls, delay_us);
    fprintf(f, "SLOWDISK by_kind");
    for (int i = 0; i < KINDS; i++)
        if (by_kind[i]) fprintf(f, " %s=%ld", kind_names[i], (long)by_kind[i]);
    fprintf(f, "\nSLOWDISK in_flight_at_start");
    for (int i = 1; i < LEVELS; i++)
        if (by_level[i]) fprintf(f, " %d%s=%ld", i, i == LEVELS - 1 ? "+" : "", (long)by_level[i]);
    fprintf(f, "\n");
    if (out) fclose(f);
}
