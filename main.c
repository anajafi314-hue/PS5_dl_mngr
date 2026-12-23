/*
 * PS5 Download Manager Payload - Final Robust Version
 * Target: PlayStation 5 (FreeBSD / Prospero), ps5-payload-dev/sdk
 *
 * Improvements over previous version:
 *  - All critical bug fixes (parallel error, chunk HTTP check, resume, cancel, remove)
 *  - Security: file:// URL rejected, JSON buffer overflow fixed
 *  - Speed: final URL after redirect, CURLSH for DNS/TLS, chunk retry, 512KB buffers
 *  - Robustness: .meta file for parallel state, socket recreate loop, recv loop
 *  - UX: Retry button for errored downloads, reduced log noise
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdarg.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <ctype.h>
#include <signal.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <poll.h>
#include <curl/curl.h>

#define HTTP_PORT 8080
#define DOWNLOAD_DIR "/data/ps5_downloads"
#define LOG_FILE DOWNLOAD_DIR "/dlm.log"

#define MAX_PARALLEL 8
#define PARALLEL_THRESHOLD (5LL * 1024LL * 1024LL)
#define DEFAULT_PARALLEL 4
#define MAX_RETRIES 3

/* ------------------------------------------------------------------ */
/* PS5 notification + file log                                         */
/* ------------------------------------------------------------------ */
typedef struct { char useless1[45]; char message[3075]; } notify_request_t;
extern int sceKernelSendNotificationRequest(int, notify_request_t*, size_t, int);

static FILE *g_log = NULL;
static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;

static void dlm_log(const char *fmt, ...) {
    pthread_mutex_lock(&g_log_mutex);
    if (!g_log) g_log = fopen(LOG_FILE, "a");
    if (g_log) {
        time_t now = time(NULL);
        struct tm *ti = localtime(&now);
        char ts[16];
        strftime(ts, sizeof(ts), "%H:%M:%S", ti);
        fprintf(g_log, "[%s] ", ts);
        va_list ap;
        va_start(ap, fmt);
        vfprintf(g_log, fmt, ap);
        va_end(ap);
        fprintf(g_log, "\n");
        fflush(g_log);
    }
    pthread_mutex_unlock(&g_log_mutex);
}

static void ps5_notify(const char *fmt, ...) {
    notify_request_t req;
    memset(&req, 0, sizeof(req));
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(req.message, sizeof(req.message), fmt, ap);
    va_end(ap);
    sceKernelSendNotificationRequest(0, &req, sizeof(req), 0);
    dlm_log("NOTIFY: %s", req.message);
}

/* ------------------------------------------------------------------ */
/* Shared CURL handle for DNS/TLS session caching                      */
/* ------------------------------------------------------------------ */
static pthread_once_t g_curl_once = PTHREAD_ONCE_INIT;
static int g_curl_init_result = -1;
static CURLSH *g_curlsh = NULL;
static pthread_mutex_t g_curlsh_lock = PTHREAD_MUTEX_INITIALIZER;

static void curl_share_lock_cb(CURL *h, curl_lock_data d, curl_lock_access a, void *u) {
    (void)h; (void)d; (void)a; (void)u;
    pthread_mutex_lock(&g_curlsh_lock);
}

static void curl_share_unlock_cb(CURL *h, curl_lock_data d, void *u) {
    (void)h; (void)d; (void)u;
    pthread_mutex_unlock(&g_curlsh_lock);
}

static void curl_init_once(void) {
    dlm_log("curl_global_init starting...");
    g_curl_init_result = (int)curl_global_init(CURL_GLOBAL_DEFAULT);
    if (g_curl_init_result == 0) {
        g_curlsh = curl_share_init();
        if (g_curlsh) {
            curl_share_setopt(g_curlsh, CURLSHOPT_SHARE, CURL_LOCK_DATA_DNS);
            curl_share_setopt(g_curlsh, CURLSHOPT_SHARE, CURL_LOCK_DATA_SSL_SESSION);
            curl_share_setopt(g_curlsh, CURLSHOPT_LOCKFUNC, curl_share_lock_cb);
            curl_share_setopt(g_curlsh, CURLSHOPT_UNLOCKFUNC, curl_share_unlock_cb);
        }
    }
    dlm_log("curl_global_init result=%d curlsh=%p", g_curl_init_result, (void*)g_curlsh);
}

/* ------------------------------------------------------------------ */
/* Task model                                                          */
/* ------------------------------------------------------------------ */
#define MAX_TASKS 64

typedef enum {
    TASK_QUEUED = 0, TASK_DOWNLOADING, TASK_PAUSED,
    TASK_COMPLETED, TASK_ERROR, TASK_CANCELLED
} task_status_t;

typedef struct {
    int id;
    char url[2048];
    char filename[256];
    char filepath[512];
    char meta_path[600];
    task_status_t status;
    pthread_t thread;
    volatile int thread_running, cancel_flag, pause_flag;

    long long resume_offset;
    long long downloaded_bytes;
    long long total_bytes;
    double speed_kbps;
    time_t last_update;
    long long last_bytes;

    int parallel;
    long long chunk_progress[MAX_PARALLEL];
    volatile int chunk_error;
    char final_url[2048];

    CURL *curl;
    FILE *fp;
} download_task_t;

static download_task_t g_tasks[MAX_TASKS];
static int g_task_count = 0, g_next_id = 1;
static pthread_mutex_t g_tasks_mutex = PTHREAD_MUTEX_INITIALIZER;

static const char *status_str(task_status_t s) {
    switch (s) {
        case TASK_QUEUED: return "queued";
        case TASK_DOWNLOADING: return "downloading";
        case TASK_PAUSED: return "paused";
        case TASK_COMPLETED: return "completed";
        case TASK_ERROR: return "error";
        case TASK_CANCELLED: return "cancelled";
        default: return "unknown";
    }
}

static download_task_t *find_task_locked(int id) {
    for (int i = 0; i < g_task_count; i++)
        if (g_tasks[i].id == id) return &g_tasks[i];
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */
static int is_valid_url(const char *url) {
    if (!url) return 0;
    if (strncmp(url, "http://", 7) == 0) return 1;
    if (strncmp(url, "https://", 8) == 0) return 1;
    return 0;
}

static void json_escape(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    /* Reserve 6 bytes for worst-case \uXXXX escape */
    for (size_t i = 0; src[i] && j + 6 < dst_size; i++) {
        unsigned char c = (unsigned char)src[i];
        if (c == '"' || c == '\\') { dst[j++] = '\\'; dst[j++] = (char)c; }
        else if (c == '\n') { dst[j++] = '\\'; dst[j++] = 'n'; }
        else if (c == '\r') { dst[j++] = '\\'; dst[j++] = 'r'; }
        else if (c == '\t') { dst[j++] = '\\'; dst[j++] = 't'; }
        else if (c < 0x20) j += snprintf(dst + j, dst_size - j, "\\u%04x", c);
        else dst[j++] = (char)c;
    }
    dst[j] = '\0';
}

static void url_decode(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 1 < dst_size; i++) {
        if (src[i] == '%' && isxdigit((unsigned char)src[i+1]) &&
            isxdigit((unsigned char)src[i+2])) {
            char hex[3] = { src[i+1], src[i+2], 0 };
            dst[j++] = (char)strtol(hex, NULL, 16);
            i += 2;
        } else if (src[i] == '+') dst[j++] = ' ';
        else dst[j++] = src[i];
    }
    dst[j] = '\0';
}

static int parse_query_param(const char *query, const char *key,
                             char *out, size_t out_size) {
    char pattern[128];
    snprintf(pattern, sizeof(pattern), "%s=", key);
    const char *p = strstr(query, pattern);
    if (!p) return 0;
    p += strlen(pattern);
    const char *end = strchr(p, '&');
    size_t len = end ? (size_t)(end - p) : strlen(p);
    if (len >= out_size) len = out_size - 1;
    memcpy(out, p, len);
    out[len] = '\0';
    return 1;
}

static void sanitize_filename(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 1 < dst_size; i++) {
        unsigned char c = (unsigned char)src[i];
        if (c == '/' || c == '\\' || c == ':' || c == '*' ||
            c == '?' || c == '"' || c == '<' || c == '>' || c == '|') continue;
        if (c == '.' && src[i+1] == '.') { i++; continue; }
        dst[j++] = (char)c;
    }
    dst[j] = '\0';
    /* Reject '.' and '..' as full filename */
    if (dst[0] == '\0' || strcmp(dst, ".") == 0 || strcmp(dst, "..") == 0) {
        snprintf(dst, dst_size, "download.bin");
    }
}

static void extract_filename_from_url(const char *url, char *out, size_t out_size) {
    const char *q = strchr(url, '?');
    size_t len = q ? (size_t)(q - url) : strlen(url);
    char tmp[2048];
    if (len >= sizeof(tmp)) len = sizeof(tmp) - 1;
    memcpy(tmp, url, len);
    tmp[len] = '\0';
    const char *slash = strrchr(tmp, '/');
    const char *name = slash ? slash + 1 : tmp;
    char decoded[512];
    url_decode(name, decoded, sizeof(decoded));
    sanitize_filename(decoded, out, out_size);
}

/* ------------------------------------------------------------------ */
/* Meta file (parallel state persistence)                              */
/* ------------------------------------------------------------------ */
static void save_meta(download_task_t *task, long long file_size) {
    FILE *f = fopen(task->meta_path, "wb");
    if (!f) { dlm_log("save_meta: fopen failed err=%d", errno); return; }
    fprintf(f, "filesize=%lld\n", file_size);
    fprintf(f, "parallel=%d\n", task->parallel);
    if (task->final_url[0]) fprintf(f, "final_url=%s\n", task->final_url);
    for (int i = 0; i < task->parallel && i < MAX_PARALLEL; i++) {
        fprintf(f, "chunk%d=%lld\n", i, task->chunk_progress[i]);
    }
    fclose(f);
}

static int load_meta(download_task_t *task, long long *file_size_out) {
    FILE *f = fopen(task->meta_path, "rb");
    if (!f) return 0;
    char line[2200];
    int loaded = 0;
    *file_size_out = 0;
    while (fgets(line, sizeof(line), f)) {
        long long val = 0;
        int idx = -1;
        if (sscanf(line, "filesize=%lld", &val) == 1 && val > 0) {
            *file_size_out = val;
            loaded = 1;
        } else if (sscanf(line, "chunk%d=%lld", &idx, &val) == 2 &&
                   idx >= 0 && idx < MAX_PARALLEL) {
            task->chunk_progress[idx] = val;
        } else if (strncmp(line, "final_url=", 10) == 0) {
            char *p = line + 10;
            char *nl = strchr(p, '\n');
            if (nl) *nl = '\0';
            strncpy(task->final_url, p, sizeof(task->final_url) - 1);
        }
    }
    fclose(f);
    return loaded;
}

/* ------------------------------------------------------------------ */
/* libcurl callbacks - single-connection mode                          */
/* ------------------------------------------------------------------ */
static size_t write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    download_task_t *task = (download_task_t *)userdata;
    size_t realsize = size * nmemb;
    size_t written = fwrite(ptr, 1, realsize, task->fp);
    if (written != realsize) return 0;
    __atomic_fetch_add(&task->downloaded_bytes, (long long)written, __ATOMIC_RELAXED);
    return written;
}

static int progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                       curl_off_t ultotal, curl_off_t ulnow) {
    (void)dlnow; (void)ultotal; (void)ulnow;
    download_task_t *task = (download_task_t *)clientp;
    if (task->cancel_flag || task->pause_flag) return 1;

    time_t now = time(NULL);
    if (now == task->last_update) return 0;

    pthread_mutex_lock(&g_tasks_mutex);
    if (dltotal > 0) task->total_bytes = task->resume_offset + (long long)dltotal;
    if (now > task->last_update) {
        double elapsed = difftime(now, task->last_update);
        if (elapsed >= 1.0) {
            long long downloaded = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);
            long long delta = downloaded - task->last_bytes;
            task->speed_kbps = (delta / elapsed) / 1024.0;
            task->last_bytes = downloaded;
            task->last_update = now;
        }
    }
    pthread_mutex_unlock(&g_tasks_mutex);
    return 0;
}

static int sockopt_cb(void *clientp, curl_socket_t fd, curlsocktype purpose) {
    (void)clientp; (void)purpose;
    int bufsize = 1024 * 1024;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof(bufsize));
    return CURL_SOCKOPT_OK;
}

/* ------------------------------------------------------------------ */
/* Parallel download support                                           */
/* ------------------------------------------------------------------ */
struct probe_result {
    long long file_size;
    int supports_range;
};

static size_t probe_header_cb(char *buf, size_t size, size_t nitems, void *userdata) {
    struct probe_result *pr = userdata;
    size_t len = size * nitems;
    if (len > 14 && strncasecmp(buf, "Content-Range:", 14) == 0) {
        char *slash = strchr(buf, '/');
        if (slash) {
            long long sz = atoll(slash + 1);
            if (sz > 0) {
                pr->file_size = sz;
                pr->supports_range = 1;
            }
        }
    }
    return len;
}

static size_t discard_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    (void)ptr; (void)userdata;
    return size * nmemb;
}

typedef struct chunk_ctx {
    download_task_t *task;
    int index;
    long long chunk_start;
    long long chunk_end;
    long long bytes_written;
    int fd;
    CURL *curl;
    int http_status;
} chunk_ctx_t;

static size_t chunk_header_cb(char *buf, size_t size, size_t nitems, void *userdata) {
    chunk_ctx_t *ctx = userdata;
    size_t len = size * nitems;
    if (len > 8 && strncasecmp(buf, "HTTP/", 5) == 0) {
        const char *sp = strchr(buf, ' ');
        if (sp) {
            int s = atoi(sp + 1);
            ctx->http_status = s;
        }
    }
    return len;
}

static size_t chunk_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    chunk_ctx_t *ctx = userdata;
    size_t realsize = size * nmemb;

    /* Reject data if server ignored Range and sent 200 (full file) */
    if (ctx->http_status != 206) {
        __atomic_store_n(&ctx->task->chunk_error, 1, __ATOMIC_RELAXED);
        dlm_log("chunk %d: HTTP %d (not 206), aborting",
                ctx->index, ctx->http_status);
        return 0;
    }

    long long chunk_size = ctx->chunk_end - ctx->chunk_start + 1;
    long long max_write = chunk_size - ctx->bytes_written;
    if (max_write <= 0) return 0;

    size_t to_write = ((long long)realsize > max_write) ? (size_t)max_write : realsize;
    ssize_t n = pwrite(ctx->fd, ptr, to_write,
                       ctx->chunk_start + ctx->bytes_written);
    if (n != (ssize_t)to_write) {
        __atomic_store_n(&ctx->task->chunk_error, 1, __ATOMIC_RELAXED);
        return 0;
    }

    ctx->bytes_written += n;
    __atomic_fetch_add(&ctx->task->downloaded_bytes, (long long)n, __ATOMIC_RELAXED);

    /* If chunk complete, ask curl to stop (avoid extra traffic) */
    if (ctx->bytes_written >= chunk_size) return 0;
    return realsize;
}

static int chunk_progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                              curl_off_t ultotal, curl_off_t ulnow) {
    (void)dltotal; (void)dlnow; (void)ultotal; (void)ulnow;
    chunk_ctx_t *ctx = clientp;
    if (ctx->task->cancel_flag || ctx->task->pause_flag) return 1;
    time_t now = time(NULL);
    if (now > ctx->task->last_update) {
        double elapsed = difftime(now, ctx->task->last_update);
        if (elapsed >= 1.0) {
            long long total = __atomic_load_n(&ctx->task->downloaded_bytes, __ATOMIC_RELAXED);
            long long delta = total - ctx->task->last_bytes;
            ctx->task->speed_kbps = (delta / elapsed) / 1024.0;
            ctx->task->last_bytes = total;
            ctx->task->last_update = now;
        }
    }
    return 0;
}

static void *chunk_worker(void *arg) {
    chunk_ctx_t *ctx = arg;
    download_task_t *task = ctx->task;
    const long long chunk_size = ctx->chunk_end - ctx->chunk_start + 1;

    ctx->curl = curl_easy_init();
    if (!ctx->curl) {
        __atomic_store_n(&task->chunk_error, 1, __ATOMIC_RELAXED);
        return NULL;
    }

    const char *url_to_use = task->final_url[0] ? task->final_url : task->url;

    /* Common setup - kept across retries (connection reuse) */
    curl_easy_setopt(ctx->curl, CURLOPT_URL, url_to_use);
    curl_easy_setopt(ctx->curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(ctx->curl, CURLOPT_SSL_VERIFYPEER, 0L);
    curl_easy_setopt(ctx->curl, CURLOPT_SSL_VERIFYHOST, 0L);
    curl_easy_setopt(ctx->curl, CURLOPT_WRITEFUNCTION, chunk_write_cb);
    curl_easy_setopt(ctx->curl, CURLOPT_WRITEDATA, ctx);
    curl_easy_setopt(ctx->curl, CURLOPT_HEADERFUNCTION, chunk_header_cb);
    curl_easy_setopt(ctx->curl, CURLOPT_HEADERDATA, ctx);
    curl_easy_setopt(ctx->curl, CURLOPT_XFERINFOFUNCTION, chunk_progress_cb);
    curl_easy_setopt(ctx->curl, CURLOPT_XFERINFODATA, ctx);
    curl_easy_setopt(ctx->curl, CURLOPT_NOPROGRESS, 0L);
    curl_easy_setopt(ctx->curl, CURLOPT_BUFFERSIZE, 524288L);
    curl_easy_setopt(ctx->curl, CURLOPT_TCP_NODELAY, 1L);
    curl_easy_setopt(ctx->curl, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(ctx->curl, CURLOPT_TCP_KEEPALIVE, 1L);
    curl_easy_setopt(ctx->curl, CURLOPT_USERAGENT,
                     "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                     "AppleWebKit/537.36 (KHTML, like Gecko) "
                     "Chrome/120.0.0.0 Safari/537.36");
    curl_easy_setopt(ctx->curl, CURLOPT_CONNECTTIMEOUT, 30L);
    curl_easy_setopt(ctx->curl, CURLOPT_LOW_SPEED_LIMIT, 100L);
    curl_easy_setopt(ctx->curl, CURLOPT_LOW_SPEED_TIME, 30L);
    curl_easy_setopt(ctx->curl, CURLOPT_SOCKOPTFUNCTION, sockopt_cb);
    if (g_curlsh) curl_easy_setopt(ctx->curl, CURLOPT_SHARE, g_curlsh);

    for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
        if (task->cancel_flag || task->pause_flag) break;

        long long remaining = chunk_size - ctx->bytes_written;
        if (remaining <= 0) break;

        char range[64];
        snprintf(range, sizeof(range), "%lld-%lld",
                 ctx->chunk_start + ctx->bytes_written, ctx->chunk_end);
        curl_easy_setopt(ctx->curl, CURLOPT_RANGE, range);
        ctx->http_status = 0;

        CURLcode res = curl_easy_perform(ctx->curl);
        long http_code = 0;
        curl_easy_getinfo(ctx->curl, CURLINFO_RESPONSE_CODE, &http_code);

        /* Boundary-abort counts as success */
        if (res == CURLE_WRITE_ERROR && ctx->bytes_written >= chunk_size &&
            ctx->http_status == 206) {
            res = CURLE_OK;
            http_code = 206;
        }

        if (res == CURLE_OK && http_code == 206) {
            dlm_log("chunk %d: OK written=%lld", ctx->index, ctx->bytes_written);
            task->chunk_progress[ctx->index] = ctx->bytes_written;
            curl_easy_cleanup(ctx->curl);
            ctx->curl = NULL;
            return NULL;
        }

        /* Hard fail if server returned non-206 (Range not supported) */
        if (ctx->http_status != 0 && ctx->http_status != 206) {
            dlm_log("chunk %d: HTTP %d on range - hard fail",
                    ctx->index, ctx->http_status);
            __atomic_store_n(&task->chunk_error, 1, __ATOMIC_RELAXED);
            break;
        }

        dlm_log("chunk %d: attempt %d failed res=%d http=%ld written=%lld",
                ctx->index, attempt + 1, (int)res, http_code, ctx->bytes_written);
        task->chunk_progress[ctx->index] = ctx->bytes_written;

        if (attempt + 1 < MAX_RETRIES) {
            sleep((attempt + 1) * 2);
        }
    }

    if (ctx->curl) {
        curl_easy_cleanup(ctx->curl);
        ctx->curl = NULL;
    }

    if (!task->cancel_flag && !task->pause_flag) {
        dlm_log("chunk %d: ALL ATTEMPTS FAILED", ctx->index);
        __atomic_store_n(&task->chunk_error, 1, __ATOMIC_RELAXED);
    }
    return NULL;
}

static int parallel_download(download_task_t *task) {
    if (task->cancel_flag) {
        unlink(task->filepath);
        unlink(task->meta_path);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_CANCELLED;
        __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
        task->total_bytes = 0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }
    if (task->pause_flag) {
        save_meta(task, task->total_bytes);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_PAUSED;
        task->speed_kbps = 0.0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }

    /* Load .meta if exists (resume) */
    long long meta_filesize = 0;
    int has_meta = load_meta(task, &meta_filesize);

    /* Probe server */
    CURL *probe = curl_easy_init();
    if (!probe) return -1;
    struct probe_result pr;
    memset(&pr, 0, sizeof(pr));

    curl_easy_setopt(probe, CURLOPT_URL, task->url);
    curl_easy_setopt(probe, CURLOPT_RANGE, "0-0");
    curl_easy_setopt(probe, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(probe, CURLOPT_SSL_VERIFYPEER, 0L);
    curl_easy_setopt(probe, CURLOPT_SSL_VERIFYHOST, 0L);
    curl_easy_setopt(probe, CURLOPT_WRITEFUNCTION, discard_cb);
    curl_easy_setopt(probe, CURLOPT_HEADERFUNCTION, probe_header_cb);
    curl_easy_setopt(probe, CURLOPT_HEADERDATA, &pr);
    curl_easy_setopt(probe, CURLOPT_TIMEOUT, 20L);
    curl_easy_setopt(probe, CURLOPT_LOW_SPEED_LIMIT, 100L);
    curl_easy_setopt(probe, CURLOPT_LOW_SPEED_TIME, 10L);
    curl_easy_setopt(probe, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(probe, CURLOPT_USERAGENT,
                     "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                     "AppleWebKit/537.36 (KHTML, like Gecko) "
                     "Chrome/120.0.0.0 Safari/537.36");

    CURLcode res = curl_easy_perform(probe);
    long probe_http = 0;
    curl_easy_getinfo(probe, CURLINFO_RESPONSE_CODE, &probe_http);

    /* Capture final URL after redirects (huge speed gain) */
    char *eff_url = NULL;
    curl_easy_getinfo(probe, CURLINFO_EFFECTIVE_URL, &eff_url);
    if (eff_url && strlen(eff_url) < sizeof(task->final_url)) {
        strncpy(task->final_url, eff_url, sizeof(task->final_url) - 1);
        task->final_url[sizeof(task->final_url) - 1] = '\0';
    }
    curl_easy_cleanup(probe);

    dlm_log("probe: res=%d http=%ld size=%lld range=%d final_url=%s",
            (int)res, probe_http, pr.file_size, pr.supports_range,
            task->final_url);

    if (res != CURLE_OK || !pr.supports_range || pr.file_size < PARALLEL_THRESHOLD) {
        dlm_log("parallel: not eligible - falling back to single");
        return -1;
    }

    /* If file size changed since meta was saved, discard old progress */
    if (has_meta && meta_filesize > 0 && meta_filesize != pr.file_size) {
        dlm_log("parallel: size changed %lld -> %lld, resetting progress",
                meta_filesize, pr.file_size);
        memset(task->chunk_progress, 0, sizeof(task->chunk_progress));
    }

    dlm_log("parallel: file_size=%lld, chunks=%d, resuming=%s",
            pr.file_size, task->parallel, has_meta ? "yes" : "no");

    int fd = open(task->filepath, O_CREAT | O_RDWR, 0644);
    if (fd < 0) { dlm_log("parallel: open err=%d", errno); return -1; }
    if (ftruncate(fd, pr.file_size) != 0) {
        dlm_log("parallel: ftruncate err=%d", errno);
        close(fd);
        return -1;
    }

    pthread_mutex_lock(&g_tasks_mutex);
    task->total_bytes = pr.file_size;
    task->resume_offset = 0;
    if (!has_meta) {
        __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
        task->last_bytes = 0;
    }
    task->last_update = time(NULL);
    pthread_mutex_unlock(&g_tasks_mutex);

    int num_chunks = task->parallel;
    if (num_chunks > MAX_PARALLEL) num_chunks = MAX_PARALLEL;
    long long chunk_size = pr.file_size / num_chunks;

    chunk_ctx_t *chunks[MAX_PARALLEL];
    pthread_t threads[MAX_PARALLEL];
    int thread_started[MAX_PARALLEL];
    memset(chunks, 0, sizeof(chunks));
    memset(thread_started, 0, sizeof(thread_started));
    __atomic_store_n(&task->chunk_error, 0, __ATOMIC_RELAXED);

    for (int i = 0; i < num_chunks; i++) {
        long long cs = (long long)i * chunk_size;
        long long ce = (i == num_chunks - 1) ? (pr.file_size - 1)
                                              : (((long long)(i + 1) * chunk_size) - 1);
        long long csize = ce - cs + 1;
        if (task->chunk_progress[i] >= csize) {
            dlm_log("parallel: chunk %d already done", i);
            continue;
        }
        chunks[i] = calloc(1, sizeof(chunk_ctx_t));
        if (!chunks[i]) {
            for (int j = 0; j < i; j++) if (chunks[j]) free(chunks[j]);
            close(fd);
            return 2;
        }
        chunks[i]->task = task;
        chunks[i]->index = i;
        chunks[i]->chunk_start = cs;
        chunks[i]->chunk_end = ce;
        chunks[i]->bytes_written = task->chunk_progress[i];
        chunks[i]->fd = fd;
    }

    save_meta(task, pr.file_size);

    for (int i = 0; i < num_chunks; i++) {
        if (!chunks[i]) continue;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_JOINABLE);
        pthread_attr_setstacksize(&attr, 512 * 1024);
        if (pthread_create(&threads[i], &attr, chunk_worker, chunks[i]) == 0) {
            thread_started[i] = 1;
        }
        pthread_attr_destroy(&attr);
    }

    for (int i = 0; i < num_chunks; i++) {
        if (thread_started[i]) pthread_join(threads[i], NULL);
    }

    for (int i = 0; i < num_chunks; i++) if (chunks[i]) free(chunks[i]);
    close(fd);

    if (task->cancel_flag) {
        unlink(task->filepath);
        unlink(task->meta_path);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_CANCELLED;
        __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
        task->total_bytes = 0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }

    if (task->pause_flag) {
        save_meta(task, pr.file_size);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_PAUSED;
        task->speed_kbps = 0.0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }

    if (__atomic_load_n(&task->chunk_error, __ATOMIC_RELAXED)) {
        dlm_log("parallel: chunk_error set, deleting partial and falling back");
        unlink(task->filepath);
        unlink(task->meta_path);
        return -1;
    }

    long long total = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);
    if (total >= pr.file_size) {
        unlink(task->meta_path);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_COMPLETED;
        task->speed_kbps = 0.0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return 0;
    }

    return 2;
}

/* ------------------------------------------------------------------ */
/* Download worker                                                     */
/* ------------------------------------------------------------------ */
static void *download_worker(void *arg) {
    download_task_t *task = (download_task_t *)arg;
    dlm_log("download_worker started id=%d parallel=%d", task->id, task->parallel);

    while (!task->cancel_flag) {
        if (task->pause_flag) {
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_PAUSED; task->speed_kbps = 0.0;
            pthread_mutex_unlock(&g_tasks_mutex);
            while (task->pause_flag && !task->cancel_flag) usleep(100000);
            if (task->cancel_flag) break;
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_DOWNLOADING;
            pthread_mutex_unlock(&g_tasks_mutex);
        }

        if (task->parallel > 1) {
            int pres = parallel_download(task);
            if (pres == 0) {
                ps5_notify("Download complete: %s", task->filename);
                task->thread_running = 0;
                return NULL;
            } else if (pres == 1) {
                task->thread_running = 0;
                return NULL;
            } else if (pres == 2) {
                /* Error - already set inside parallel_download */
                task->thread_running = 0;
                return NULL;
            }
            dlm_log("worker %d: fallback to single mode", task->id);
        }

        /* Single-connection mode with retry */
        int retry_count = 0;
        int succeeded = 0;
        while (!task->cancel_flag && retry_count < MAX_RETRIES) {
            struct stat st;
            long long existing = 0;
            if (stat(task->filepath, &st) == 0) existing = (long long)st.st_size;

            task->resume_offset = existing;
            __atomic_store_n(&task->downloaded_bytes, existing, __ATOMIC_RELAXED);
            task->last_bytes = existing;
            task->last_update = time(NULL);
            task->speed_kbps = 0.0;

            task->fp = fopen(task->filepath, "ab");
            if (!task->fp) {
                dlm_log("fopen failed err=%d", errno);
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                pthread_mutex_unlock(&g_tasks_mutex);
                break;
            }
            setvbuf(task->fp, NULL, _IOFBF, 262144);

            task->curl = curl_easy_init();
            if (!task->curl) {
                fclose(task->fp); task->fp = NULL;
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                pthread_mutex_unlock(&g_tasks_mutex);
                break;
            }

            char errbuf[CURL_ERROR_SIZE];
            errbuf[0] = 0;

            curl_easy_setopt(task->curl, CURLOPT_URL,
                             task->final_url[0] ? task->final_url : task->url);
            curl_easy_setopt(task->curl, CURLOPT_FOLLOWLOCATION, 1L);
            curl_easy_setopt(task->curl, CURLOPT_MAXREDIRS, 10L);
            curl_easy_setopt(task->curl, CURLOPT_SSL_VERIFYPEER, 0L);
            curl_easy_setopt(task->curl, CURLOPT_SSL_VERIFYHOST, 0L);
            curl_easy_setopt(task->curl, CURLOPT_WRITEFUNCTION, write_cb);
            curl_easy_setopt(task->curl, CURLOPT_WRITEDATA, task);
            curl_easy_setopt(task->curl, CURLOPT_XFERINFOFUNCTION, progress_cb);
            curl_easy_setopt(task->curl, CURLOPT_XFERINFODATA, task);
            curl_easy_setopt(task->curl, CURLOPT_NOPROGRESS, 0L);
            curl_easy_setopt(task->curl, CURLOPT_RESUME_FROM_LARGE, (curl_off_t)existing);
            curl_easy_setopt(task->curl, CURLOPT_USERAGENT,
                             "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                             "AppleWebKit/537.36 (KHTML, like Gecko) "
                             "Chrome/120.0.0.0 Safari/537.36");
            curl_easy_setopt(task->curl, CURLOPT_CONNECTTIMEOUT, 30L);
            curl_easy_setopt(task->curl, CURLOPT_FAILONERROR, 1L);
            curl_easy_setopt(task->curl, CURLOPT_ERRORBUFFER, errbuf);
            curl_easy_setopt(task->curl, CURLOPT_LOW_SPEED_LIMIT, 0L);
            curl_easy_setopt(task->curl, CURLOPT_LOW_SPEED_TIME, 0L);
            curl_easy_setopt(task->curl, CURLOPT_BUFFERSIZE, 524288L);
            curl_easy_setopt(task->curl, CURLOPT_TCP_NODELAY, 1L);
            curl_easy_setopt(task->curl, CURLOPT_TCP_KEEPALIVE, 1L);
            curl_easy_setopt(task->curl, CURLOPT_NOSIGNAL, 1L);
            curl_easy_setopt(task->curl, CURLOPT_SOCKOPTFUNCTION, sockopt_cb);
            curl_easy_setopt(task->curl, CURLOPT_HTTP_VERSION, CURL_HTTP_VERSION_2TLS);
            if (g_curlsh) curl_easy_setopt(task->curl, CURLOPT_SHARE, g_curlsh);

            CURLcode res = curl_easy_perform(task->curl);
            long http_code = 0;
            curl_easy_getinfo(task->curl, CURLINFO_RESPONSE_CODE, &http_code);
            long long dl_now = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);

            curl_easy_cleanup(task->curl);
            task->curl = NULL;
            int fclose_res = fclose(task->fp);
            task->fp = NULL;

            if (res == CURLE_OK && http_code >= 200 && http_code < 300 &&
                fclose_res == 0) {
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_COMPLETED;
                task->speed_kbps = 0.0;
                if (task->total_bytes == 0) task->total_bytes = dl_now;
                __atomic_store_n(&task->downloaded_bytes, task->total_bytes,
                                 __ATOMIC_RELAXED);
                pthread_mutex_unlock(&g_tasks_mutex);
                unlink(task->meta_path);
                ps5_notify("Download complete: %s", task->filename);
                succeeded = 1;
                break;
            }

            if (fclose_res != 0) {
                dlm_log("worker %d: fclose failed - disk full?", task->id);
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                pthread_mutex_unlock(&g_tasks_mutex);
                ps5_notify("Download error (disk?): %s", task->filename);
                break;
            }

            if (http_code == 416 && existing > 0) {
                dlm_log("worker %d: 416 on resume - restarting from 0", task->id);
                unlink(task->filepath);
                retry_count++;
                continue;
            }

            if (res == CURLE_ABORTED_BY_CALLBACK) {
                if (task->cancel_flag) {
                    unlink(task->filepath);
                    unlink(task->meta_path);
                    pthread_mutex_lock(&g_tasks_mutex);
                    task->status = TASK_CANCELLED;
                    __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
                    task->total_bytes = 0;
                    pthread_mutex_unlock(&g_tasks_mutex);
                    break;
                }
                continue;
            }

            /* Transient errors - retry */
            if (res == CURLE_OPERATION_TIMEDOUT || res == CURLE_COULDNT_CONNECT ||
                res == CURLE_GOT_NOTHING || res == CURLE_RECV_ERROR ||
                res == CURLE_SEND_ERROR) {
                retry_count++;
                if (retry_count < MAX_RETRIES) {
                    dlm_log("worker %d: transient error %d, retry %d/%d",
                            task->id, (int)res, retry_count, MAX_RETRIES);
                    sleep(retry_count * 2);
                    continue;
                }
            }

            dlm_log("worker %d: error code=%d (%s) http=%ld errbuf='%s'",
                    task->id, (int)res, curl_easy_strerror(res), http_code, errbuf);
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_ERROR;
            task->speed_kbps = 0.0;
            pthread_mutex_unlock(&g_tasks_mutex);
            ps5_notify("Download error (%d, http=%ld): %s",
                       (int)res, http_code, task->filename);
            break;
        }

        if (succeeded) break;
        if (task->status == TASK_COMPLETED || task->status == TASK_CANCELLED ||
            task->status == TASK_ERROR) break;
    }

    task->thread_running = 0;
    dlm_log("download_worker ended id=%d", task->id);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Task control                                                        */
/* ------------------------------------------------------------------ */
static int add_download_task(const char *url, const char *filename, int parallel) {
    if (!is_valid_url(url)) {
        dlm_log("add: rejected URL (only http/https): %.80s", url);
        return -1;
    }

    pthread_once(&g_curl_once, curl_init_once);
    if (g_curl_init_result != 0) {
        dlm_log("curl_global_init failed");
        return -1;
    }
    pthread_mutex_lock(&g_tasks_mutex);

    /* Skip duplicate: already downloading same URL */
    for (int i = 0; i < g_task_count; i++) {
        if (g_tasks[i].status == TASK_DOWNLOADING &&
            strcmp(g_tasks[i].url, url) == 0) {
            dlm_log("add: URL already downloading, returning id=%d", g_tasks[i].id);
            pthread_mutex_unlock(&g_tasks_mutex);
            return g_tasks[i].id;
        }
    }
    /* Skip duplicate: already completed same URL */
    for (int i = 0; i < g_task_count; i++) {
        if (g_tasks[i].status == TASK_COMPLETED &&
            strcmp(g_tasks[i].url, url) == 0) {
            dlm_log("add: URL already completed, returning id=%d", g_tasks[i].id);
            pthread_mutex_unlock(&g_tasks_mutex);
            return g_tasks[i].id;
        }
    }

    /* Find free slot (cancelled first) */
    download_task_t *t = NULL;
    for (int i = 0; i < g_task_count; i++) {
        if (g_tasks[i].status == TASK_CANCELLED && !g_tasks[i].thread_running) {
            t = &g_tasks[i];
            break;
        }
    }
    if (!t) {
        if (g_task_count >= MAX_TASKS) {
            dlm_log("add: task limit reached");
            pthread_mutex_unlock(&g_tasks_mutex);
            return -1;
        }
        t = &g_tasks[g_task_count++];
    }

    memset(t, 0, sizeof(*t));
    t->id = g_next_id++;
    snprintf(t->url, sizeof(t->url), "%s", url);
    char safe[256];
    if (filename && filename[0] != '\0') sanitize_filename(filename, safe, sizeof(safe));
    else extract_filename_from_url(url, safe, sizeof(safe));
    snprintf(t->filename, sizeof(t->filename), "%s", safe);

    /* Unique filename check against active tasks */
    for (int i = 0; i < g_task_count; i++) {
        if (&g_tasks[i] == t) continue;
        if ((g_tasks[i].status == TASK_DOWNLOADING ||
             g_tasks[i].status == TASK_PAUSED) &&
            strcmp(g_tasks[i].filename, t->filename) == 0) {
            char newname[256];
            snprintf(newname, sizeof(newname), "%s.%d", t->filename, t->id);
            snprintf(t->filename, sizeof(t->filename), "%s", newname);
            break;
        }
    }

    snprintf(t->filepath, sizeof(t->filepath), "%s/%s", DOWNLOAD_DIR, t->filename);
    snprintf(t->meta_path, sizeof(t->meta_path), "%s.meta", t->filepath);
    t->status = TASK_DOWNLOADING;
    t->thread_running = 1;
    t->parallel = parallel;
    int id = t->id;
    pthread_mutex_unlock(&g_tasks_mutex);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_attr_setstacksize(&attr, 1024 * 1024);
    int pret = pthread_create(&t->thread, &attr, download_worker, t);
    pthread_attr_destroy(&attr);

    if (pret != 0) {
        dlm_log("download pthread_create failed: %d", pret);
        pthread_mutex_lock(&g_tasks_mutex);
        t->status = TASK_ERROR;
        t->thread_running = 0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return -1;
    }
    ps5_notify("Download started: %s", t->filename);
    return id;
}

static void handle_action(int id, const char *cmd) {
    pthread_mutex_lock(&g_tasks_mutex);
    download_task_t *t = find_task_locked(id);
    if (!t) { pthread_mutex_unlock(&g_tasks_mutex); return; }

    if (strcmp(cmd, "pause") == 0) {
        if (t->status == TASK_DOWNLOADING) t->pause_flag = 1;
    } else if (strcmp(cmd, "resume") == 0) {
        if (t->status == TASK_PAUSED || t->status == TASK_ERROR) {
            t->pause_flag = 0;
            t->cancel_flag = 0;
            if (!t->thread_running) {
                t->status = TASK_DOWNLOADING;
                t->thread_running = 1;
                pthread_attr_t attr;
                pthread_attr_init(&attr);
                pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
                pthread_attr_setstacksize(&attr, 1024 * 1024);
                int pret = pthread_create(&t->thread, &attr, download_worker, t);
                pthread_attr_destroy(&attr);
                if (pret != 0) {
                    dlm_log("resume pthread_create failed: %d", pret);
                    t->status = TASK_ERROR;
                    t->thread_running = 0;
                }
            } else {
                t->status = TASK_DOWNLOADING;
            }
        }
    } else if (strcmp(cmd, "cancel") == 0) {
        if (t->status == TASK_COMPLETED) {
            /* Remove from view, keep file on disk */
            t->status = TASK_CANCELLED;
            __atomic_store_n(&t->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
            t->total_bytes = 0;
        } else if (t->status == TASK_ERROR || t->status == TASK_CANCELLED ||
                   t->status == TASK_PAUSED) {
            /* Delete partial file - user wants to cancel */
            unlink(t->filepath);
            unlink(t->meta_path);
            t->status = TASK_CANCELLED;
            __atomic_store_n(&t->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
            t->total_bytes = 0;
        } else {
            /* Active download - signal cancel */
            t->cancel_flag = 1;
            t->pause_flag = 0;
        }
    }
    pthread_mutex_unlock(&g_tasks_mutex);
}

/* ------------------------------------------------------------------ */
/* JSON status                                                         */
/* ------------------------------------------------------------------ */
static void build_status_json(char *buf, size_t bufsize) {
    pthread_mutex_lock(&g_tasks_mutex);
    size_t off = 0;
    off += snprintf(buf + off, bufsize - off, "[");
    int first = 1;
    for (int i = 0; i < g_task_count; i++) {
        download_task_t *t = &g_tasks[i];
        if (t->status == TASK_CANCELLED) continue;
        char esc[512];
        json_escape(t->filename, esc, sizeof(esc));
        long long dl_bytes = __atomic_load_n(&t->downloaded_bytes, __ATOMIC_RELAXED);
        double pct = (t->total_bytes > 0)
            ? (100.0 * (double)dl_bytes / (double)t->total_bytes) : 0.0;
        off += snprintf(buf + off, bufsize - off,
            "%s{\"id\":%d,\"filename\":\"%s\",\"status\":\"%s\","
            "\"downloaded_bytes\":%lld,\"total_bytes\":%lld,"
            "\"percentage\":%.1f,\"speed_kbps\":%.1f}",
            first ? "" : ",", t->id, esc, status_str(t->status),
            dl_bytes, t->total_bytes, pct, t->speed_kbps);
        first = 0;
    }
    off += snprintf(buf + off, bufsize - off, "]");
    pthread_mutex_unlock(&g_tasks_mutex);
}

/* ------------------------------------------------------------------ */
/* Web UI                                                              */
/* ------------------------------------------------------------------ */
static const char WEB_UI[] =
"<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'>"
"<meta name='viewport' content='width=device-width,initial-scale=1,"
"maximum-scale=1,user-scalable=no'>"
"<title>PS5 Download Manager</title><style>"
":root{--bg:#0b0f14;--card:#151b23;--fg:#e6edf3;--muted:#8b949e;"
"--accent:#2f81f7;--ok:#3fb950;--warn:#d29922;--err:#f85149}"
"*{box-sizing:border-box;margin:0;padding:0}"
"body{background:var(--bg);color:var(--fg);font-family:-apple-system,"
"BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;padding:12px;"
"font-size:15px;line-height:1.45}"
"h1{font-size:1.25rem;margin-bottom:12px;letter-spacing:-.02em}"
".form{display:flex;flex-direction:column;gap:8px;margin-bottom:16px}"
"input,select{background:var(--card);border:1px solid #30363d;color:var(--fg);"
"padding:12px;border-radius:8px;font-size:15px;outline:none;width:100%}"
"input:focus,select:focus{border-color:var(--accent)}"
"button{background:var(--accent);color:#fff;border:none;padding:12px;"
"border-radius:8px;font-size:15px;font-weight:600;cursor:pointer;width:100%}"
"button:active{opacity:.75}"
".task{background:var(--card);border:1px solid #21262d;border-radius:12px;"
"padding:12px;margin-bottom:10px}"
".task-head{display:flex;justify-content:space-between;gap:8px;margin-bottom:8px}"
".fname{font-weight:600;word-break:break-all;font-size:.95rem}"
".status{font-size:.75rem;text-transform:uppercase;letter-spacing:.04em;"
"padding:2px 8px;border-radius:999px;background:#21262d;"
"color:var(--muted);white-space:nowrap}"
".status.downloading{color:var(--accent)}"
".status.completed{color:var(--ok)}"
".status.paused{color:var(--warn)}"
".status.error{color:var(--err)}"
".progress{height:8px;background:#21262d;border-radius:4px;overflow:hidden;"
"margin-bottom:6px}"
".bar{height:100%;background:linear-gradient(90deg,var(--accent),#58a6ff);"
"border-radius:4px;transition:width .3s ease}"
".meta{display:flex;justify-content:space-between;font-size:.8rem;"
"color:var(--muted);margin-bottom:8px}"
".btns{display:flex;gap:8px;flex-wrap:wrap}"
".btn{width:auto;flex:1;padding:8px 10px;font-size:.85rem;"
"border-radius:6px;min-width:80px}"
".btn.pause{background:#30363d;color:var(--fg)}"
".btn.resume{background:var(--ok)}"
".btn.cancel{background:#3d1f1f;color:var(--err)}"
".empty{color:var(--muted);text-align:center;padding:32px 0}"
"</style></head><body>"
"<h1>PS5 Download Manager</h1>"
"<div class='form'>"
"<input id='url' type='url' placeholder='Paste direct download URL'"
" autocomplete='off'>"
"<input id='filename' type='text' placeholder='Filename (optional)'"
" autocomplete='off'>"
"<select id='parallel'>"
"<option value='1'>Single connection</option>"
"<option value='2'>2 parallel</option>"
"<option value='4' selected>4 parallel (recommended)</option>"
"<option value='8'>8 parallel</option>"
"</select>"
"<button onclick='addDownload()'>Add Download</button></div>"
"<div id='tasks'><p class='empty'>No downloads yet.</p></div>"
"<script>"
"function addDownload(){"
"const url=document.getElementById('url').value.trim();"
"const fn=document.getElementById('filename').value.trim();"
"const par=document.getElementById('parallel').value;"
"if(!url)return;"
"const body='url='+encodeURIComponent(url)+"
"'&filename='+encodeURIComponent(fn)+'&parallel='+par;"
"fetch('/api/add',{method:'POST',headers:{'Content-Type':"
"'application/x-www-form-urlencoded'},body}).then(poll);"
"document.getElementById('url').value='';"
"document.getElementById('filename').value=''"
"}"
"function action(id,cmd){fetch('/api/action?id='+id+'&cmd='+cmd).then(poll)}"
"function fmt(b){if(!b)return '0 B';const k=1024,s=['B','KB','MB','GB','TB'];"
"const i=Math.floor(Math.log(b)/Math.log(k));"
"return (b/Math.pow(k,i)).toFixed(1)+' '+s[i]}"
"function poll(){"
"fetch('/api/status').then(r=>r.json()).then(tasks=>{"
"const el=document.getElementById('tasks');"
"if(!tasks.length){el.innerHTML='<p class=\"empty\">No downloads yet.</p>';return}"
"el.innerHTML=tasks.map(t=>{"
"const p=t.percentage||0;"
"const sp=t.speed_kbps>1024?(t.speed_kbps/1024).toFixed(1)+' MB/s':"
"t.speed_kbps.toFixed(0)+' KB/s';"
"let b='';"
"if(t.status==='downloading')b=`<button class='btn pause'"
" onclick='action(${t.id}, &quot;pause&quot;)'>Pause</button>"
"<button class='btn cancel' onclick='action(${t.id}, &quot;cancel&quot;)'>"
"Cancel</button>`;"
"else if(t.status==='paused')b=`<button class='btn resume'"
" onclick='action(${t.id}, &quot;resume&quot;)'>Resume</button>"
"<button class='btn cancel' onclick='action(${t.id}, &quot;cancel&quot;)'>"
"Cancel</button>`;"
"else if(t.status==='error')b=`<button class='btn resume'"
" onclick='action(${t.id}, &quot;resume&quot;)'>Retry</button>"
"<button class='btn cancel' onclick='action(${t.id}, &quot;cancel&quot;)'>"
"Remove</button>`;"
"else b=`<button class='btn cancel'"
" onclick='action(${t.id}, &quot;cancel&quot;)'>Remove</button>`;"
"return `<div class='task'><div class='task-head'>"
"<span class='fname'>${t.filename}</span>"
"<span class='status ${t.status}'>${t.status}</span></div>"
"<div class='progress'><div class='bar' style='width:${p}%'></div></div>"
"<div class='meta'><span>${fmt(t.downloaded_bytes)} / "
"${fmt(t.total_bytes)}</span>"
"<span>${t.status==='downloading'?sp:''}</span></div>"
"<div class='btns'>${b}</div></div>`"
"}).join('')"
"}).catch(()=>{})"
"}"
"poll();setInterval(poll,1500);"
"</script></body></html>\n";

/* ------------------------------------------------------------------ */
/* HTTP helpers                                                        */
/* ------------------------------------------------------------------ */
static void send_all(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            break;
        }
        sent += (size_t)n;
    }
}

static void send_response(int fd, int status_code, const char *ct, const char *body) {
    const char *st = "OK";
    if (status_code == 404) st = "Not Found";
    else if (status_code == 400) st = "Bad Request";
    else if (status_code == 500) st = "Internal Server Error";
    char header[512];
    int hlen = snprintf(header, sizeof(header),
        "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\n"
        "Connection: close\r\nAccess-Control-Allow-Origin: *\r\n\r\n",
        status_code, st, ct, strlen(body));
    if (hlen < 0) return;
    send_all(fd, header, (size_t)hlen);
    send_all(fd, body, strlen(body));
}

static void handle_add(int fd, const char *params) {
    char url_enc[2048] = {0}, fn_enc[512] = {0}, par_s[16] = {0};
    char url[2048] = {0}, filename[256] = {0};
    if (!parse_query_param(params, "url", url_enc, sizeof(url_enc))) {
        send_response(fd, 400, "application/json", "{\"error\":\"missing url\"}");
        return;
    }
    parse_query_param(params, "filename", fn_enc, sizeof(fn_enc));
    url_decode(url_enc, url, sizeof(url));
    url_decode(fn_enc, filename, sizeof(filename));

    int parallel = DEFAULT_PARALLEL;
    if (parse_query_param(params, "parallel", par_s, sizeof(par_s))) {
        parallel = atoi(par_s);
        if (parallel < 1) parallel = 1;
        if (parallel > MAX_PARALLEL) parallel = MAX_PARALLEL;
    }

    int id = add_download_task(url, filename, parallel);
    if (id < 0) {
        send_response(fd, 500, "application/json", "{\"error\":\"failed\"}");
        return;
    }
    char resp[128];
    snprintf(resp, sizeof(resp), "{\"id\":%d,\"status\":\"added\"}", id);
    send_response(fd, 200, "application/json", resp);
}

static void handle_action_req(int fd, const char *params) {
    char id_s[32] = {0}, cmd[32] = {0};
    if (!parse_query_param(params, "id", id_s, sizeof(id_s)) ||
        !parse_query_param(params, "cmd", cmd, sizeof(cmd))) {
        send_response(fd, 400, "application/json", "{\"error\":\"missing\"}");
        return;
    }
    handle_action(atoi(id_s), cmd);
    send_response(fd, 200, "application/json", "{\"ok\":true}");
}

/* ------------------------------------------------------------------ */
/* Connection thread - recv loop for POST with body                    */
/* ------------------------------------------------------------------ */
static ssize_t recv_full(int fd, char *buf, size_t bufsize) {
    ssize_t total = 0;
    time_t start = time(NULL);
    while (total < (ssize_t)bufsize - 1) {
        ssize_t n = recv(fd, buf + total, bufsize - 1 - total, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            break;
        }
        total += n;
        buf[total] = '\0';

        char *end = strstr(buf, "\r\n\r\n");
        if (end) {
            if (strncmp(buf, "POST", 4) != 0) return total;
            char *cl = strcasestr(buf, "Content-Length:");
            if (!cl) return total;
            long long clen = atoll(cl + 15);
            size_t header_len = (size_t)(end - buf) + 4;
            if ((ssize_t)(header_len + (size_t)clen) <= total) return total;
        }
        if (time(NULL) - start > 5) break;
    }
    return total;
}

static void *connection_thread(void *arg) {
    if (!arg) return NULL;
    int fd = *(int *)arg;
    free(arg);

    struct timeval tv = { .tv_sec = 5, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    char *req = malloc(16384);
    if (!req) { close(fd); return NULL; }

    ssize_t n = recv_full(fd, req, 16384);
    if (n <= 0) { free(req); close(fd); return NULL; }

    char method[16] = {0}, raw_path[1024] = {0};
    sscanf(req, "%15s %1023s", method, raw_path);
    char *q = strchr(raw_path, '?');
    char path[1024];
    const char *query = "";
    if (q) {
        size_t plen = (size_t)(q - raw_path);
        if (plen >= sizeof(path)) plen = sizeof(path) - 1;
        memcpy(path, raw_path, plen);
        path[plen] = '\0';
        query = q + 1;
    } else snprintf(path, sizeof(path), "%s", raw_path);

    if (strcmp(path, "/api/status") != 0 && strcmp(path, "/api/ping") != 0) {
        dlm_log("REQ: %s %s", method, path);
    }

    if (strcmp(path, "/") == 0) {
        send_response(fd, 200, "text/html; charset=utf-8", WEB_UI);
    } else if (strcmp(path, "/api/status") == 0) {
        char *json = malloc(65536);
        if (json) {
            build_status_json(json, 65536);
            send_response(fd, 200, "application/json", json);
            free(json);
        } else {
            send_response(fd, 500, "text/plain", "oom");
        }
    } else if (strcmp(path, "/api/add") == 0) {
        if (strcmp(method, "POST") == 0) {
            const char *body = strstr(req, "\r\n\r\n");
            handle_add(fd, body ? body + 4 : "");
        } else handle_add(fd, query);
    } else if (strcmp(path, "/api/action") == 0) {
        handle_action_req(fd, query);
    } else if (strcmp(path, "/api/ping") == 0) {
        send_response(fd, 200, "text/plain", "pong");
    } else {
        send_response(fd, 404, "text/plain", "Not Found");
    }

    free(req);
    close(fd);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Network helper                                                      */
/* ------------------------------------------------------------------ */
static void get_local_ips(char *out, size_t out_size) {
    struct ifaddrs *ifaddr = NULL;
    if (getifaddrs(&ifaddr) == -1) {
        snprintf(out, out_size, "unknown");
        return;
    }
    out[0] = '\0';
    size_t pos = 0;
    int count = 0;
    for (struct ifaddrs *ifa = ifaddr; ifa; ifa = ifa->ifa_next) {
        if (!ifa->ifa_addr) continue;
        if (ifa->ifa_addr->sa_family != AF_INET) continue;
        if (ifa->ifa_flags & IFF_LOOPBACK) continue;
        if (!(ifa->ifa_flags & IFF_UP)) continue;
        struct sockaddr_in *sin = (struct sockaddr_in *)ifa->ifa_addr;
        if (sin->sin_addr.s_addr == 0) continue;
        char ipstr[32];
        inet_ntop(AF_INET, &sin->sin_addr, ipstr, sizeof(ipstr));
        if (count > 0 && pos < out_size - 2)
            pos += (size_t)snprintf(out + pos, out_size - pos, ", ");
        if (pos < out_size - 32)
            pos += (size_t)snprintf(out + pos, out_size - pos, "%s", ipstr);
        count++;
    }
    freeifaddrs(ifaddr);
    if (out[0] == '\0') snprintf(out, out_size, "unknown");
}

/* ------------------------------------------------------------------ */
/* Listen socket setup                                                 */
/* ------------------------------------------------------------------ */
static int setup_listen_socket(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { dlm_log("socket() failed err=%d", errno); return -1; }

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(HTTP_PORT);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        dlm_log("bind() failed err=%d", errno);
        close(fd);
        return -1;
    }
    if (listen(fd, 16) < 0) {
        dlm_log("listen() failed err=%d", errno);
        close(fd);
        return -1;
    }
    return fd;
}

/* ------------------------------------------------------------------ */
/* Main                                                                */
/* ------------------------------------------------------------------ */
int main(void) {
    signal(SIGPIPE, SIG_IGN);

    dlm_log("====================================");
    dlm_log("DLM START (pid=%d)", getpid());

    if (mkdir(DOWNLOAD_DIR, 0755) != 0 && errno != EEXIST) {
        dlm_log("mkdir fail err=%d", errno);
    }

    char ips[256] = {0};
    get_local_ips(ips, sizeof(ips));
    dlm_log("IPs: %s", ips);

    int listen_fd = setup_listen_socket();
    if (listen_fd < 0) {
        ps5_notify("DLM: socket setup failed");
        return 1;
    }

    dlm_log("server listening on port %d", HTTP_PORT);
    ps5_notify("PS5 Download Manager\nhttp://%s:%d", ips, HTTP_PORT);

    int loop_count = 0;
    int accept_err_count = 0;

    for (;;) {
        /* If listen_fd became invalid and recreate failed, keep trying */
        if (listen_fd < 0) {
            dlm_log("listen_fd invalid, retrying in 3s");
            sleep(3);
            listen_fd = setup_listen_socket();
            if (listen_fd < 0) continue;
            dlm_log("listen_fd recreated");
            accept_err_count = 0;
        }

        loop_count++;
        struct pollfd pfd = { .fd = listen_fd, .events = POLLIN, .revents = 0 };
        int pret = poll(&pfd, 1, 5000);
        if (pret == 0) {
            if (loop_count % 60 == 0) dlm_log("heartbeat loop=%d", loop_count);
            continue;
        }
        if (pret < 0) {
            int e = errno;
            if (e == EINTR) continue;
            dlm_log("poll err=%d", e);
            usleep(100000);
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            int e = errno;
            if (e == EINTR || e == EAGAIN || e == EWOULDBLOCK) continue;
            accept_err_count++;
            if (accept_err_count <= 3) {
                dlm_log("accept fail err=%d (count=%d)", e, accept_err_count);
            }
            if (accept_err_count >= 3) {
                dlm_log("socket dead after %d errors, recreating...", accept_err_count);
                close(listen_fd);
                listen_fd = -1;
                sleep(1);
                listen_fd = setup_listen_socket();
                if (listen_fd < 0) {
                    dlm_log("recreate failed, will retry in main loop");
                } else {
                    dlm_log("socket recreated successfully");
                    accept_err_count = 0;
                }
            } else {
                usleep(100000);
            }
            continue;
        }
        accept_err_count = 0;

        /* Only log ACCEPT every 50 connections to reduce noise */
        if (loop_count % 50 == 0) {
            char client_ip[32] = "?";
            inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip));
            dlm_log("ACCEPT from %s fd=%d loop=%d", client_ip, client_fd, loop_count);
        }

        int *pfd_ptr = malloc(sizeof(int));
        if (!pfd_ptr) { close(client_fd); continue; }
        *pfd_ptr = client_fd;

        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_attr_setstacksize(&attr, 1024 * 1024);
        pthread_t t;
        int pret2 = pthread_create(&t, &attr, connection_thread, pfd_ptr);
        pthread_attr_destroy(&attr);

        if (pret2 != 0) {
            free(pfd_ptr);
            close(client_fd);
        }
    }
}
