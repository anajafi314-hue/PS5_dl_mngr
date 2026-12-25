/*
 * PS5 Download Manager Payload - Fully Fixed Version
 * Target: PlayStation 5 (FreeBSD / Prospero), ps5-payload-dev/sdk
 *
 * Includes all 18 fixes + 2 corrections:
 * - UI: removed parallel=6 and parallel=8 (server throttles per-connection)
 * - chunk_error: restore file cleanup before fallback to single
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
#include <dirent.h>
#include <curl/curl.h>

#define HTTP_PORT               8080
#define DOWNLOAD_DIR            "/data/ps5_downloads"
#define LOG_FILE                DOWNLOAD_DIR "/dlm.log"

#define MAX_PARALLEL            8
#define PARALLEL_THRESHOLD      (5LL * 1024LL * 1024LL)
#define DEFAULT_PARALLEL        4
#define MAX_RETRIES             5
#define MAX_ACTIVE_DOWNLOADS    4
#define MAX_TASKS               64
#define META_SAVE_INTERVAL_SEC  8
#define LOG_FILE_MAX_SIZE       (3 * 1024 * 1024)

/* ------------------------------------------------------------------ */
/* Diagnostic logging                                                  */
/* ------------------------------------------------------------------ */
typedef enum { LOG_DEBUG = 0, LOG_INFO = 1, LOG_WARN = 2, LOG_ERROR = 3 } log_level_t;

static FILE *g_log = NULL;
static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static log_level_t g_log_level = LOG_INFO;

static void dlm_log(log_level_t level, const char *fmt, ...) {
    if (level < g_log_level) return;
    pthread_mutex_lock(&g_log_mutex);
    if (!g_log) g_log = fopen(LOG_FILE, "a");
    if (g_log) {
        fseek(g_log, 0, SEEK_END);
        long sz = ftell(g_log);
        if (sz > LOG_FILE_MAX_SIZE) {
            fclose(g_log);
            g_log = NULL;
            unlink(LOG_FILE ".old");
            rename(LOG_FILE, LOG_FILE ".old");
            g_log = fopen(LOG_FILE, "a");
        }
        time_t now = time(NULL);
        struct tm *ti = localtime(&now);
        char ts[24];
        strftime(ts, sizeof(ts), "%m-%d %H:%M:%S", ti);
        const char *lvl = (level == LOG_ERROR) ? "ERR" :
                          (level == LOG_WARN)  ? "WRN" :
                          (level == LOG_DEBUG) ? "DBG" : "INF";
        fprintf(g_log, "[%s] %s ", ts, lvl);
        va_list ap;
        va_start(ap, fmt);
        vfprintf(g_log, fmt, ap);
        va_end(ap);
        fprintf(g_log, "\n");
        fflush(g_log);
    }
    pthread_mutex_unlock(&g_log_mutex);
}
#define LOG_DEBUG(...) dlm_log(LOG_DEBUG, __VA_ARGS__)
#define LOG_INFO(...)  dlm_log(LOG_INFO,  __VA_ARGS__)
#define LOG_WARN(...)  dlm_log(LOG_WARN,  __VA_ARGS__)
#define LOG_ERROR(...) dlm_log(LOG_ERROR, __VA_ARGS__)

/* ------------------------------------------------------------------ */
/* PS5 notification                                                    */
/* ------------------------------------------------------------------ */
typedef struct { char useless1[45]; char message[3075]; } notify_request_t;
extern int sceKernelSendNotificationRequest(int, notify_request_t*, size_t, int);

static void ps5_notify(const char *fmt, ...) {
    notify_request_t req;
    memset(&req, 0, sizeof(req));
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(req.message, sizeof(req.message), fmt, ap);
    va_end(ap);
    sceKernelSendNotificationRequest(0, &req, sizeof(req), 0);
    LOG_INFO("NOTIFY: %s", req.message);
}

/* ------------------------------------------------------------------ */
/* Shared CURL                                                         */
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
    LOG_INFO("CURL: global_init starting");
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
    LOG_INFO("CURL: global_init result=%d curlsh=%p", g_curl_init_result, (void*)g_curlsh);
}

/* ------------------------------------------------------------------ */
/* Task model                                                          */
/* ------------------------------------------------------------------ */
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
    time_t last_speed_log;
    time_t start_time;
    time_t pause_start;
    long long total_paused;
    int parallel;
    long long chunk_progress[MAX_PARALLEL];
    volatile int chunk_error;
    volatile int force_cancel_chunks;
    char final_url[2048];
    CURL *curl;
    FILE *fp;
    time_t last_meta_save;
} download_task_t;

static download_task_t g_tasks[MAX_TASKS];
static int g_task_count = 0, g_next_id = 1;
static pthread_mutex_t g_tasks_mutex = PTHREAD_MUTEX_INITIALIZER;
static int g_active_downloads = 0;

static const char *status_str(task_status_t s) {
    switch (s) {
        case TASK_QUEUED:      return "queued";
        case TASK_DOWNLOADING: return "downloading";
        case TASK_PAUSED:      return "paused";
        case TASK_COMPLETED:   return "completed";
        case TASK_ERROR:       return "error";
        case TASK_CANCELLED:   return "cancelled";
        default:               return "unknown";
    }
}

static download_task_t *find_task_locked(int id) {
    for (int i = 0; i < g_task_count; i++)
        if (g_tasks[i].id == id) return &g_tasks[i];
    return NULL;
}

static int count_active_locked(void) {
    int n = 0;
    for (int i = 0; i < g_task_count; i++)
        if (g_tasks[i].status == TASK_DOWNLOADING) n++;
    return n;
}

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */
static int is_valid_url(const char *url) {
    if (!url) return 0;
    return (strncmp(url, "http://", 7) == 0 || strncmp(url, "https://", 8) == 0);
}

static void json_escape(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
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
    if (dst[0] == '\0' || strcmp(dst, ".") == 0 || strcmp(dst, "..") == 0)
        snprintf(dst, dst_size, "download.bin");
}

static void extract_filename_from_url(const char *url, char *out, size_t out_size) {
    const char *q = strchr(url, '?');
    size_t len = q ? (size_t)(q - url) : strlen(url);
    char tmp[2048];
    if (len >= sizeof(tmp)) len = sizeof(tmp) - 1;
    memcpy(tmp, url, len); tmp[len] = '\0';
    const char *slash = strrchr(tmp, '/');
    const char *name = slash ? slash + 1 : tmp;
    char decoded[512];
    url_decode(name, decoded, sizeof(decoded));
    sanitize_filename(decoded, out, out_size);
}

static const char *fmt_size(long long b, char *buf, size_t bufsize) {
    const char *units[] = {"B", "KB", "MB", "GB", "TB"};
    double v = (double)b; int i = 0;
    while (v >= 1024 && i < 4) { v /= 1024; i++; }
    snprintf(buf, bufsize, "%.2f%s", v, units[i]);
    return buf;
}

static const char *UA =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36";

/* ------------------------------------------------------------------ */
/* Meta file                                                           */
/* ------------------------------------------------------------------ */
static void save_meta(download_task_t *task, long long file_size) {
    FILE *f = fopen(task->meta_path, "wb");
    if (!f) {
        LOG_WARN("META-SAVE: TASK-%d fopen err=%d", task->id, errno);
        return;
    }
    fprintf(f, "filesize=%lld\n", file_size);
    fprintf(f, "parallel=%d\n", task->parallel);
    if (task->final_url[0])
        fprintf(f, "final_url=%s\n", task->final_url);
    for (int i = 0; i < task->parallel && i < MAX_PARALLEL; i++)
        fprintf(f, "chunk%d=%lld\n", i, task->chunk_progress[i]);
    fclose(f);
    task->last_meta_save = time(NULL);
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
    if (loaded)
        LOG_INFO("META-LOAD: TASK-%d size=%lld", task->id, *file_size_out);
    return loaded;
}

/* ------------------------------------------------------------------ */
/* curl callbacks                                                      */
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
    if (dltotal > 0)
        task->total_bytes = task->resume_offset + (long long)dltotal;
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
    if (task->last_speed_log == 0) task->last_speed_log = now;
    if (now - task->last_speed_log >= 30) {
        long long dl = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);
        double pct = task->total_bytes > 0 ? 100.0 * (double)dl / (double)task->total_bytes : 0.0;
        char b1[32], b2[32];
        LOG_INFO("SPEED TASK-%d: %s/%s (%.1f%%) %.0fKB/s",
                 task->id, fmt_size(dl, b1, sizeof(b1)),
                 fmt_size(task->total_bytes, b2, sizeof(b2)), pct, task->speed_kbps);
        task->last_speed_log = now;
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
/* Probe                                                               */
/* ------------------------------------------------------------------ */
struct probe_result {
    long long file_size;
    int supports_range;
    int redirect_count;
    char first_location[1024];
};

static size_t probe_header_cb(char *buf, size_t size, size_t nitems, void *userdata) {
    struct probe_result *pr = userdata;
    size_t len = size * nitems;
    char line[512];
    size_t tlen = len < sizeof(line) - 1 ? len : sizeof(line) - 1;
    memcpy(line, buf, tlen);
    while (tlen > 0 && (line[tlen-1] == '\n' || line[tlen-1] == '\r')) tlen--;
    line[tlen] = '\0';
    if (len > 8 && strncasecmp(buf, "HTTP/", 5) == 0) {
        const char *sp = strchr(buf, ' ');
        if (sp) {
            int code = atoi(sp + 1);
            if (code >= 300 && code < 400) pr->redirect_count++;
        }
        LOG_DEBUG("PROBE: %s", line);
    } else if (len > 8 && strncasecmp(buf, "Location:", 9) == 0) {
        LOG_INFO("PROBE: %s", line);
    } else if (len > 14 && strncasecmp(buf, "Content-Range:", 14) == 0) {
        char *slash = strchr(buf, '/');
        if (slash) {
            long long sz = atoll(slash + 1);
            if (sz > 0) {
                pr->file_size = sz;
                pr->supports_range = 1;
            }
        }
        LOG_INFO("PROBE: %s", line);
    }
    return len;
}

static size_t discard_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    (void)ptr; (void)userdata;
    return size * nmemb;
}

/* ------------------------------------------------------------------ */
/* Chunk worker                                                        */
/* ------------------------------------------------------------------ */
typedef struct chunk_ctx {
    download_task_t *task;
    int index;
    long long chunk_start, chunk_end, bytes_written;
    int fd;
    CURL *curl;
    int http_status;
} chunk_ctx_t;

static size_t chunk_header_cb(char *buf, size_t size, size_t nitems, void *userdata) {
    chunk_ctx_t *ctx = userdata;
    size_t len = size * nitems;
    if (len > 8 && strncasecmp(buf, "HTTP/", 5) == 0) {
        const char *sp = strchr(buf, ' ');
        if (sp) ctx->http_status = atoi(sp + 1);
    }
    return len;
}

static size_t chunk_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    chunk_ctx_t *ctx = userdata;
    size_t realsize = size * nmemb;
    if (ctx->http_status != 206) {
        __atomic_store_n(&ctx->task->chunk_error, 1, __ATOMIC_RELAXED);
        __atomic_store_n(&ctx->task->force_cancel_chunks, 1, __ATOMIC_RELAXED);
        LOG_ERROR("CHUNK-%d: TASK-%d HTTP %d not 206",
                  ctx->index, ctx->task->id, ctx->http_status);
        return 0;
    }
    long long chunk_size = ctx->chunk_end - ctx->chunk_start + 1;
    long long max_write = chunk_size - ctx->bytes_written;
    if (max_write <= 0) return 0;
    size_t to_write = ((long long)realsize > max_write) ? (size_t)max_write : realsize;
    ssize_t n = pwrite(ctx->fd, ptr, to_write, ctx->chunk_start + ctx->bytes_written);
    if (n != (ssize_t)to_write) {
        __atomic_store_n(&ctx->task->chunk_error, 1, __ATOMIC_RELAXED);
        __atomic_store_n(&ctx->task->force_cancel_chunks, 1, __ATOMIC_RELAXED);
        LOG_ERROR("CHUNK-%d: TASK-%d pwrite err=%d",
                  ctx->index, ctx->task->id, errno);
        return 0;
    }
    ctx->bytes_written += n;
    __atomic_fetch_add(&ctx->task->downloaded_bytes, (long long)n, __ATOMIC_RELAXED);
    if (ctx->bytes_written >= chunk_size) return 0;
    return realsize;
}

static int chunk_progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                              curl_off_t ultotal, curl_off_t ulnow) {
    (void)dltotal; (void)dlnow; (void)ultotal; (void)ulnow;
    chunk_ctx_t *ctx = clientp;
    download_task_t *task = ctx->task;

    if (task->cancel_flag || task->pause_flag ||
        __atomic_load_n(&task->force_cancel_chunks, __ATOMIC_RELAXED))
        return 1;

    time_t now = time(NULL);
    if (now > task->last_update) {
        double elapsed = difftime(now, task->last_update);
        if (elapsed >= 1.0) {
            long long total = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);
            long long delta = total - task->last_bytes;
            task->speed_kbps = (delta / elapsed) / 1024.0;
            task->last_bytes = total;
            task->last_update = now;
        }
    }

    if (now - task->last_meta_save >= META_SAVE_INTERVAL_SEC) {
        task->chunk_progress[ctx->index] = ctx->bytes_written;
        save_meta(task, task->total_bytes);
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
        __atomic_store_n(&task->force_cancel_chunks, 1, __ATOMIC_RELAXED);
        return NULL;
    }
    const char *url_to_use = task->final_url[0] ? task->final_url : task->url;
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
    curl_easy_setopt(ctx->curl, CURLOPT_USERAGENT, UA);
    curl_easy_setopt(ctx->curl, CURLOPT_CONNECTTIMEOUT, 30L);
    curl_easy_setopt(ctx->curl, CURLOPT_LOW_SPEED_LIMIT, 100L);
    curl_easy_setopt(ctx->curl, CURLOPT_LOW_SPEED_TIME, 90L);
    curl_easy_setopt(ctx->curl, CURLOPT_SOCKOPTFUNCTION, sockopt_cb);
    if (g_curlsh) curl_easy_setopt(ctx->curl, CURLOPT_SHARE, g_curlsh);

    for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
        if (task->cancel_flag || task->pause_flag ||
            __atomic_load_n(&task->force_cancel_chunks, __ATOMIC_RELAXED))
            break;
        if (chunk_size - ctx->bytes_written <= 0) break;

        char range[64];
        snprintf(range, sizeof(range), "%lld-%lld",
                 ctx->chunk_start + ctx->bytes_written, ctx->chunk_end);
        curl_easy_setopt(ctx->curl, CURLOPT_RANGE, range);
        ctx->http_status = 0;

        LOG_INFO("CHUNK-%d: TASK-%d attempt=%d range=%s",
                 ctx->index, task->id, attempt + 1, range);
        CURLcode res = curl_easy_perform(ctx->curl);
        long http_code = 0;
        curl_easy_getinfo(ctx->curl, CURLINFO_RESPONSE_CODE, &http_code);

        if (res == CURLE_WRITE_ERROR && ctx->bytes_written >= chunk_size &&
            ctx->http_status == 206) {
            res = CURLE_OK;
            http_code = 206;
        }

        if (res == CURLE_OK && http_code == 206) {
            LOG_INFO("CHUNK-%d: TASK-%d OK written=%lld",
                     ctx->index, task->id, ctx->bytes_written);
            task->chunk_progress[ctx->index] = ctx->bytes_written;
            curl_easy_cleanup(ctx->curl);
            ctx->curl = NULL;
            return NULL;
        }

        if (ctx->http_status != 0 && ctx->http_status != 206) {
            LOG_ERROR("CHUNK-%d: TASK-%d HTTP %d hard fail",
                      ctx->index, task->id, ctx->http_status);
            __atomic_store_n(&task->chunk_error, 1, __ATOMIC_RELAXED);
            __atomic_store_n(&task->force_cancel_chunks, 1, __ATOMIC_RELAXED);
            break;
        }

        LOG_WARN("CHUNK-%d: TASK-%d attempt=%d FAILED res=%d(%s) http=%ld written=%lld",
                 ctx->index, task->id, attempt + 1, (int)res,
                 curl_easy_strerror(res), http_code, ctx->bytes_written);
        task->chunk_progress[ctx->index] = ctx->bytes_written;
        if (attempt + 1 < MAX_RETRIES)
            sleep((attempt + 1) * 2);
    }

    if (ctx->curl) {
        curl_easy_cleanup(ctx->curl);
        ctx->curl = NULL;
    }
    if (!task->cancel_flag && !task->pause_flag) {
        LOG_ERROR("CHUNK-%d: TASK-%d ALL FAILED written=%lld/%lld",
                  ctx->index, task->id, ctx->bytes_written, chunk_size);
        __atomic_store_n(&task->chunk_error, 1, __ATOMIC_RELAXED);
        __atomic_store_n(&task->force_cancel_chunks, 1, __ATOMIC_RELAXED);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Parallel download                                                   */
/* ------------------------------------------------------------------ */
static int parallel_download(download_task_t *task) {
    int fd = -1;

    if (task->cancel_flag) {
        unlink(task->filepath);
        unlink(task->meta_path);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_CANCELLED;
        __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
        task->total_bytes = 0;
        g_active_downloads = count_active_locked();
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }
    if (task->pause_flag) {
        save_meta(task, task->total_bytes);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_PAUSED;
        task->speed_kbps = 0.0;
        if (task->pause_start == 0) task->pause_start = time(NULL);
        g_active_downloads = count_active_locked();
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }

    long long meta_filesize = 0;
    int has_meta = load_meta(task, &meta_filesize);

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
    curl_easy_setopt(probe, CURLOPT_USERAGENT, UA);

    LOG_INFO("PROBE: TASK-%d start url=%.120s", task->id, task->url);
    time_t pstart = time(NULL);
    CURLcode res = curl_easy_perform(probe);
    long probe_http = 0;
    curl_easy_getinfo(probe, CURLINFO_RESPONSE_CODE, &probe_http);
    char *eff_url = NULL;
    curl_easy_getinfo(probe, CURLINFO_EFFECTIVE_URL, &eff_url);
    if (eff_url && strlen(eff_url) < sizeof(task->final_url)) {
        strncpy(task->final_url, eff_url, sizeof(task->final_url) - 1);
        task->final_url[sizeof(task->final_url) - 1] = '\0';
    }
    curl_easy_cleanup(probe);

    int probe_elapsed = (int)(time(NULL) - pstart);
    LOG_INFO("PROBE: TASK-%d result res=%d(%s) http=%ld size=%lld range=%d "
             "redirects=%d elapsed=%ds",
             task->id, (int)res, curl_easy_strerror(res), probe_http,
             pr.file_size, pr.supports_range, pr.redirect_count, probe_elapsed);

    if (res != CURLE_OK || !pr.supports_range || pr.file_size < PARALLEL_THRESHOLD) {
        LOG_WARN("PROBE: TASK-%d not eligible for parallel", task->id);
        return -1;
    }
    if (has_meta && meta_filesize > 0 && meta_filesize != pr.file_size) {
        LOG_WARN("PROBE: TASK-%d size changed %lld->%lld, resetting",
                 task->id, meta_filesize, pr.file_size);
        memset(task->chunk_progress, 0, sizeof(task->chunk_progress));
    }

    fd = open(task->filepath, O_CREAT | O_RDWR, 0644);
    if (fd < 0) {
        LOG_ERROR("PARALLEL: TASK-%d open err=%d", task->id, errno);
        return -1;
    }
    if (ftruncate(fd, pr.file_size) != 0) {
        LOG_ERROR("PARALLEL: TASK-%d ftruncate err=%d", task->id, errno);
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
    task->last_meta_save = time(NULL);
    pthread_mutex_unlock(&g_tasks_mutex);

    int num_chunks = task->parallel;
    if (num_chunks > MAX_PARALLEL) num_chunks = MAX_PARALLEL;
    long long chunk_size = pr.file_size / num_chunks;
    LOG_INFO("PARALLEL: TASK-%d start chunks=%d chunk_size=%lld total=%lld",
             task->id, num_chunks, chunk_size, pr.file_size);

    chunk_ctx_t *chunks[MAX_PARALLEL];
    pthread_t threads[MAX_PARALLEL];
    int thread_started[MAX_PARALLEL];
    memset(chunks, 0, sizeof(chunks));
    memset(thread_started, 0, sizeof(thread_started));
    __atomic_store_n(&task->chunk_error, 0, __ATOMIC_RELAXED);
    __atomic_store_n(&task->force_cancel_chunks, 0, __ATOMIC_RELAXED);

    for (int i = 0; i < num_chunks; i++) {
        long long cs = (long long)i * chunk_size;
        long long ce = (i == num_chunks - 1) ? (pr.file_size - 1)
                                              : (((long long)(i + 1) * chunk_size) - 1);
        long long csize = ce - cs + 1;
        if (task->chunk_progress[i] >= csize) continue;

        chunks[i] = calloc(1, sizeof(chunk_ctx_t));
        if (!chunks[i]) {
            LOG_ERROR("PARALLEL: TASK-%d calloc failed", task->id);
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
        pthread_attr_setstacksize(&attr, 384 * 1024);
        if (pthread_create(&threads[i], &attr, chunk_worker, chunks[i]) == 0)
            thread_started[i] = 1;
        else
            LOG_ERROR("PARALLEL: TASK-%d pthread_create chunk %d failed", task->id, i);
        pthread_attr_destroy(&attr);
    }

    for (int i = 0; i < num_chunks; i++)
        if (thread_started[i]) pthread_join(threads[i], NULL);

    for (int i = 0; i < num_chunks; i++)
        if (chunks[i]) free(chunks[i]);

    close(fd);
    fd = -1;

    if (task->cancel_flag) {
        unlink(task->filepath);
        unlink(task->meta_path);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_CANCELLED;
        __atomic_store_n(&task->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
        task->total_bytes = 0;
        g_active_downloads = count_active_locked();
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }
    if (task->pause_flag) {
        save_meta(task, pr.file_size);
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_PAUSED;
        task->speed_kbps = 0.0;
        if (task->pause_start == 0) task->pause_start = time(NULL);
        g_active_downloads = count_active_locked();
        pthread_mutex_unlock(&g_tasks_mutex);
        return 1;
    }

    /* FIX 2: on chunk_error, delete partial file before fallback */
    if (__atomic_load_n(&task->chunk_error, __ATOMIC_RELAXED)) {
        LOG_ERROR("PARALLEL: TASK-%d chunk_error, fallback to single", task->id);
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
        g_active_downloads = count_active_locked();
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
    LOG_INFO("TASK-%d: worker started parallel=%d", task->id, task->parallel);

    while (!task->cancel_flag) {
        if (task->pause_flag) {
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_PAUSED;
            task->speed_kbps = 0.0;
            if (task->pause_start == 0) task->pause_start = time(NULL);
            g_active_downloads = count_active_locked();
            pthread_mutex_unlock(&g_tasks_mutex);
            LOG_INFO("TASK-%d: paused", task->id);
            while (task->pause_flag && !task->cancel_flag)
                usleep(100000);
            if (task->cancel_flag) break;
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_DOWNLOADING;
            g_active_downloads = count_active_locked();
            pthread_mutex_unlock(&g_tasks_mutex);
            LOG_INFO("TASK-%d: resumed", task->id);
        }

        if (task->parallel > 1) {
            int pres = parallel_download(task);
            if (pres == 0) {
                time_t elapsed = (time(NULL) - task->start_time) - task->total_paused;
                if (elapsed <= 0) elapsed = 1;
                char sz[32];
                long long avg = (task->total_bytes / elapsed) / 1024;
                LOG_INFO("TASK-%d COMPLETE (parallel): size=%s elapsed=%llds avg=%lldKB/s",
                         task->id, fmt_size(task->total_bytes, sz, sizeof(sz)),
                         (long long)elapsed, avg);
                ps5_notify("Download complete: %s", task->filename);
                task->thread_running = 0;
                return NULL;
            } else if (pres == 1) {
                task->thread_running = 0;
                return NULL;
            } else if (pres == 2) {
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                g_active_downloads = count_active_locked();
                pthread_mutex_unlock(&g_tasks_mutex);
                LOG_ERROR("TASK-%d ERROR (parallel)", task->id);
                ps5_notify("Download error (parallel): %s", task->filename);
                task->thread_running = 0;
                return NULL;
            }
            LOG_WARN("TASK-%d: fallback to single mode", task->id);
        }

        int retry_count = 0;
        int succeeded = 0;
        while (!task->cancel_flag && retry_count < MAX_RETRIES) {
            struct stat st;
            long long existing = 0;
            if (stat(task->filepath, &st) == 0)
                existing = (long long)st.st_size;

            task->resume_offset = existing;
            __atomic_store_n(&task->downloaded_bytes, existing, __ATOMIC_RELAXED);
            task->last_bytes = existing;
            task->last_update = time(NULL);
            task->speed_kbps = 0.0;

            task->fp = fopen(task->filepath, "ab");
            if (!task->fp) {
                LOG_ERROR("TASK-%d: fopen err=%d", task->id, errno);
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                g_active_downloads = count_active_locked();
                pthread_mutex_unlock(&g_tasks_mutex);
                break;
            }
            setvbuf(task->fp, NULL, _IOFBF, 262144);

            task->curl = curl_easy_init();
            if (!task->curl) {
                fclose(task->fp);
                task->fp = NULL;
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                g_active_downloads = count_active_locked();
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
            curl_easy_setopt(task->curl, CURLOPT_USERAGENT, UA);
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

            LOG_INFO("SINGLE: TASK-%d start existing=%lld", task->id, existing);
            time_t req_start = time(NULL);
            CURLcode res = curl_easy_perform(task->curl);
            int req_elapsed = (int)(time(NULL) - req_start);
            long http_code = 0;
            curl_easy_getinfo(task->curl, CURLINFO_RESPONSE_CODE, &http_code);
            long long dl_now = __atomic_load_n(&task->downloaded_bytes, __ATOMIC_RELAXED);

            curl_easy_cleanup(task->curl);
            task->curl = NULL;
            int fclose_res = fclose(task->fp);
            task->fp = NULL;

            if (res == CURLE_OK && http_code >= 200 && http_code < 300 && fclose_res == 0) {
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_COMPLETED;
                task->speed_kbps = 0.0;
                if (task->total_bytes == 0) task->total_bytes = dl_now;
                __atomic_store_n(&task->downloaded_bytes, task->total_bytes, __ATOMIC_RELAXED);
                g_active_downloads = count_active_locked();
                pthread_mutex_unlock(&g_tasks_mutex);
                unlink(task->meta_path);
                time_t total_elapsed = (time(NULL) - task->start_time) - task->total_paused;
                if (total_elapsed <= 0) total_elapsed = 1;
                long long avg = (task->total_bytes / total_elapsed) / 1024;
                char sz[32];
                LOG_INFO("TASK-%d COMPLETE (single): size=%s elapsed=%llds avg=%lldKB/s",
                         task->id, fmt_size(task->total_bytes, sz, sizeof(sz)),
                         (long long)total_elapsed, avg);
                ps5_notify("Download complete: %s", task->filename);
                succeeded = 1;
                break;
            }

            if (fclose_res != 0) {
                LOG_ERROR("TASK-%d: fclose err=%d", task->id, errno);
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_ERROR;
                g_active_downloads = count_active_locked();
                pthread_mutex_unlock(&g_tasks_mutex);
                break;
            }

            LOG_ERROR("TASK-%d CURL-ERR: code=%d(%s) http=%ld elapsed=%ds "
                      "errbuf='%s' downloaded=%lld",
                      task->id, (int)res, curl_easy_strerror(res),
                      http_code, req_elapsed, errbuf, dl_now);

            if (http_code == 416 && existing > 0) {
                LOG_WARN("TASK-%d: 416, restarting from 0", task->id);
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
                    g_active_downloads = count_active_locked();
                    pthread_mutex_unlock(&g_tasks_mutex);
                    LOG_INFO("TASK-%d: cancelled", task->id);
                    break;
                }
                if (task->pause_flag) {
                    break;
                }
                continue;
            }

            if (res == CURLE_OPERATION_TIMEDOUT || res == CURLE_COULDNT_CONNECT ||
                res == CURLE_GOT_NOTHING || res == CURLE_RECV_ERROR ||
                res == CURLE_SEND_ERROR || res == CURLE_PARTIAL_FILE) {
                retry_count++;
                if (retry_count < MAX_RETRIES) {
                    int wait = retry_count * 3;
                    LOG_WARN("TASK-%d: retry %d/%d after %ds",
                             task->id, retry_count, MAX_RETRIES, wait);
                    sleep(wait);
                    continue;
                }
            }

            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_ERROR;
            task->speed_kbps = 0.0;
            g_active_downloads = count_active_locked();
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
    LOG_INFO("TASK-%d: worker ended", task->id);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Task control                                                        */
/* ------------------------------------------------------------------ */
static int add_download_task(const char *url, const char *filename, int parallel) {
    if (!is_valid_url(url)) {
        LOG_WARN("ADD: rejected URL: %.80s", url);
        return -1;
    }
    pthread_once(&g_curl_once, curl_init_once);
    if (g_curl_init_result != 0) {
        LOG_ERROR("ADD: curl_global_init failed");
        return -1;
    }

    pthread_mutex_lock(&g_tasks_mutex);

    for (int i = 0; i < g_task_count; i++) {
        if ((g_tasks[i].status == TASK_DOWNLOADING ||
             g_tasks[i].status == TASK_QUEUED ||
             g_tasks[i].status == TASK_PAUSED) &&
            strcmp(g_tasks[i].url, url) == 0) {
            LOG_INFO("ADD: duplicate in progress id=%d", g_tasks[i].id);
            pthread_mutex_unlock(&g_tasks_mutex);
            return g_tasks[i].id;
        }
    }

    download_task_t *t = NULL;
    for (int i = 0; i < g_task_count; i++) {
        if (g_tasks[i].status == TASK_CANCELLED && !g_tasks[i].thread_running) {
            t = &g_tasks[i];
            break;
        }
    }
    if (!t) {
        if (g_task_count >= MAX_TASKS) {
            LOG_ERROR("ADD: task limit reached");
            pthread_mutex_unlock(&g_tasks_mutex);
            return -1;
        }
        t = &g_tasks[g_task_count++];
    }

    memset(t, 0, sizeof(*t));
    t->id = g_next_id++;
    snprintf(t->url, sizeof(t->url), "%s", url);

    char safe[256];
    if (filename && filename[0] != '\0')
        sanitize_filename(filename, safe, sizeof(safe));
    else
        extract_filename_from_url(url, safe, sizeof(safe));
    snprintf(t->filename, sizeof(t->filename), "%s", safe);

    for (int i = 0; i < g_task_count; i++) {
        if (&g_tasks[i] == t) continue;
        if (g_tasks[i].status != TASK_CANCELLED &&
            strcmp(g_tasks[i].filename, t->filename) == 0) {
            char newname[256];
            snprintf(newname, sizeof(newname), "%s.%d", t->filename, t->id);
            snprintf(t->filename, sizeof(t->filename), "%s", newname);
            break;
        }
    }

    snprintf(t->filepath, sizeof(t->filepath), "%s/%s", DOWNLOAD_DIR, t->filename);
    snprintf(t->meta_path, sizeof(t->meta_path), "%s.meta", t->filepath);

    int active = count_active_locked();
    if (active >= MAX_ACTIVE_DOWNLOADS) {
        t->status = TASK_QUEUED;
        t->thread_running = 0;
        LOG_INFO("ADD: TASK-%d queued (active=%d >= %d)", t->id, active, MAX_ACTIVE_DOWNLOADS);
        pthread_mutex_unlock(&g_tasks_mutex);
        ps5_notify("Queued: %s", t->filename);
        return t->id;
    }

    t->status = TASK_DOWNLOADING;
    t->thread_running = 1;
    t->parallel = parallel;
    t->start_time = time(NULL);
    g_active_downloads = active + 1;
    int id = t->id;
    LOG_INFO("ADD: TASK-%d parallel=%d filename=%s", id, parallel, t->filename);
    pthread_mutex_unlock(&g_tasks_mutex);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_attr_setstacksize(&attr, 512 * 1024);
    int pret = pthread_create(&t->thread, &attr, download_worker, t);
    pthread_attr_destroy(&attr);
    if (pret != 0) {
        LOG_ERROR("ADD: pthread_create failed %d", pret);
        pthread_mutex_lock(&g_tasks_mutex);
        t->status = TASK_ERROR;
        t->thread_running = 0;
        g_active_downloads = count_active_locked();
        pthread_mutex_unlock(&g_tasks_mutex);
        return -1;
    }
    ps5_notify("Download started: %s", t->filename);
    return id;
}

static void try_start_queued(void) {
    pthread_mutex_lock(&g_tasks_mutex);
    if (count_active_locked() >= MAX_ACTIVE_DOWNLOADS) {
        pthread_mutex_unlock(&g_tasks_mutex);
        return;
    }
    for (int i = 0; i < g_task_count; i++) {
        download_task_t *t = &g_tasks[i];
        if (t->status == TASK_QUEUED && !t->thread_running) {
            t->status = TASK_DOWNLOADING;
            t->thread_running = 1;
            t->start_time = time(NULL);
            t->pause_flag = 0;
            t->cancel_flag = 0;
            g_active_downloads = count_active_locked();
            pthread_mutex_unlock(&g_tasks_mutex);

            pthread_attr_t attr;
            pthread_attr_init(&attr);
            pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
            pthread_attr_setstacksize(&attr, 512 * 1024);
            int pret = pthread_create(&t->thread, &attr, download_worker, t);
            pthread_attr_destroy(&attr);
            if (pret != 0) {
                pthread_mutex_lock(&g_tasks_mutex);
                t->status = TASK_ERROR;
                t->thread_running = 0;
                g_active_downloads = count_active_locked();
                pthread_mutex_unlock(&g_tasks_mutex);
            } else {
                ps5_notify("Started from queue: %s", t->filename);
            }
            return;
        }
    }
    pthread_mutex_unlock(&g_tasks_mutex);
}

static void handle_action(int id, const char *cmd) {
    pthread_mutex_lock(&g_tasks_mutex);
    download_task_t *t = find_task_locked(id);
    if (!t) {
        LOG_WARN("ACTION: id=%d not found cmd=%s", id, cmd);
        pthread_mutex_unlock(&g_tasks_mutex);
        return;
    }
    LOG_INFO("ACTION: TASK-%d cmd=%s current=%s", id, cmd, status_str(t->status));

    if (strcmp(cmd, "pause") == 0) {
        if (t->status == TASK_DOWNLOADING)
            t->pause_flag = 1;
    } else if (strcmp(cmd, "resume") == 0) {
        if (t->status == TASK_PAUSED || t->status == TASK_ERROR || t->status == TASK_QUEUED) {
            if (t->pause_start) {
                t->total_paused += (long long)(time(NULL) - t->pause_start);
                t->pause_start = 0;
            }
            t->pause_flag = 0;
            t->cancel_flag = 0;

            int active = count_active_locked();
            if (active >= MAX_ACTIVE_DOWNLOADS && t->status != TASK_DOWNLOADING) {
                t->status = TASK_QUEUED;
                LOG_INFO("ACTION: TASK-%d re-queued (limit)", id);
            } else if (!t->thread_running) {
                t->status = TASK_DOWNLOADING;
                t->thread_running = 1;
                pthread_attr_t attr;
                pthread_attr_init(&attr);
                pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
                pthread_attr_setstacksize(&attr, 512 * 1024);
                int pret = pthread_create(&t->thread, &attr, download_worker, t);
                pthread_attr_destroy(&attr);
                if (pret != 0) {
                    LOG_ERROR("RESUME: TASK-%d pthread_create failed %d", id, pret);
                    t->status = TASK_ERROR;
                    t->thread_running = 0;
                }
            } else {
                t->status = TASK_DOWNLOADING;
            }
            g_active_downloads = count_active_locked();
        }
    } else if (strcmp(cmd, "cancel") == 0) {
        if (t->status == TASK_COMPLETED) {
            t->status = TASK_CANCELLED;
            __atomic_store_n(&t->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
            t->total_bytes = 0;
            LOG_INFO("ACTION: TASK-%d removed (file kept)", id);
        } else if (t->status == TASK_ERROR || t->status == TASK_CANCELLED ||
                   t->status == TASK_PAUSED || t->status == TASK_QUEUED) {
            unlink(t->filepath);
            unlink(t->meta_path);
            t->status = TASK_CANCELLED;
            __atomic_store_n(&t->downloaded_bytes, 0LL, __ATOMIC_RELAXED);
            t->total_bytes = 0;
            LOG_INFO("ACTION: TASK-%d cancelled, file deleted", id);
        } else {
            t->cancel_flag = 1;
            t->pause_flag = 0;
            __atomic_store_n(&t->force_cancel_chunks, 1, __ATOMIC_RELAXED);
        }
        g_active_downloads = count_active_locked();
    }
    pthread_mutex_unlock(&g_tasks_mutex);

    try_start_queued();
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
        double pct = t->total_bytes > 0 ? 100.0 * (double)dl_bytes / (double)t->total_bytes : 0.0;

        double eta = 0.0;
        if (t->status == TASK_DOWNLOADING && t->speed_kbps > 1.0 && t->total_bytes > dl_bytes) {
            double remain_kb = (t->total_bytes - dl_bytes) / 1024.0;
            eta = remain_kb / t->speed_kbps;
        }

        off += snprintf(buf + off, bufsize - off,
            "%s{\"id\":%d,\"filename\":\"%s\",\"status\":\"%s\","
            "\"downloaded_bytes\":%lld,\"total_bytes\":%lld,"
            "\"percentage\":%.1f,\"speed_kbps\":%.1f,\"eta_sec\":%.0f}",
            first ? "" : ",", t->id, esc, status_str(t->status),
            dl_bytes, t->total_bytes, pct, t->speed_kbps, eta);
        first = 0;
    }
    off += snprintf(buf + off, bufsize - off, "]");
    pthread_mutex_unlock(&g_tasks_mutex);
}

/* ------------------------------------------------------------------ */
/* Web UI with Export + ETA + FIXED select (no 6, no 8)                */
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
".tabs{display:flex;gap:6px;margin-bottom:14px}"
".tab{flex:1;padding:10px;background:var(--card);border:1px solid #30363d;"
"color:var(--muted);border-radius:8px;cursor:pointer;font-weight:600;"
"text-align:center;font-size:14px;font-family:inherit}"
".tab.active{background:var(--accent);color:#fff;border-color:var(--accent)}"
".form{display:flex;flex-direction:column;gap:8px;margin-bottom:16px}"
"input,select{background:var(--card);border:1px solid #30363d;color:var(--fg);"
"padding:12px;border-radius:8px;font-size:15px;outline:none;width:100%}"
"input:focus,select:focus{border-color:var(--accent)}"
"button{background:var(--accent);color:#fff;border:none;padding:12px;"
"border-radius:8px;font-size:15px;font-weight:600;cursor:pointer;width:100%;"
"font-family:inherit}"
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
".status.queued{color:#a371f7}"
".progress{height:8px;background:#21262d;border-radius:4px;overflow:hidden;"
"margin-bottom:6px}"
".bar{height:100%;background:linear-gradient(90deg,var(--accent),#58a6ff);"
"border-radius:4px;transition:width .3s ease}"
".meta{display:flex;justify-content:space-between;font-size:.8rem;"
"color:var(--muted);margin-bottom:8px;flex-wrap:wrap;gap:4px}"
".btns{display:flex;gap:8px;flex-wrap:wrap}"
".btn{width:auto;flex:1;padding:8px 10px;font-size:.85rem;"
"border-radius:6px;min-width:80px}"
".btn.pause{background:#30363d;color:var(--fg)}"
".btn.resume{background:var(--ok)}"
".btn.cancel{background:#3d1f1f;color:var(--err)}"
".empty{color:var(--muted);text-align:center;padding:32px 0}"
".log-toolbar{display:flex;justify-content:space-between;margin-bottom:10px;"
"gap:8px;align-items:center}"
".log-filters{display:flex;gap:6px;flex-wrap:wrap}"
".log-filter{padding:6px 12px;font-size:12px;border-radius:6px;cursor:pointer;"
"border:1px solid #30363d;background:var(--card);color:var(--muted);"
"font-weight:600;font-family:inherit;width:auto}"
".log-filter.active.log-filter-info{background:#3fb95030;color:#3fb950;"
"border-color:#3fb950}"
".log-filter.active.log-filter-warn{background:#d2992230;color:#d29922;"
"border-color:#d29922}"
".log-filter.active.log-filter-error{background:#f8514930;color:#f85149;"
"border-color:#f85149}"
".log-filter.active.log-filter-debug{background:#8b949e30;color:#8b949e;"
"border-color:#8b949e}"
".export-menu{position:relative}"
".export-btn{padding:6px 12px;font-size:12px;border-radius:6px;cursor:pointer;"
"border:1px solid #30363d;background:var(--card);color:var(--fg);"
"font-weight:600;font-family:inherit;width:auto}"
".export-btn:active{opacity:.75}"
".export-dropdown{position:absolute;top:100%;right:0;margin-top:4px;"
"background:var(--card);border:1px solid #30363d;border-radius:8px;"
"min-width:180px;z-index:100;box-shadow:0 4px 12px rgba(0,0,0,0.5)}"
".export-dropdown button{display:block;width:100%;padding:8px 14px;"
"background:none;border:none;text-align:left;color:var(--fg);cursor:pointer;"
"font-size:13px;font-family:inherit;border-radius:0}"
".export-dropdown button:active{background:#21262d}"
".export-dropdown hr{border:none;border-top:1px solid #21262d;margin:4px 0}"
"#log-content{background:#050709;border:1px solid #21262d;border-radius:8px;"
"padding:10px;height:65vh;overflow-y:auto;font-family:ui-monospace,"
"'SF Mono',Menlo,Consolas,monospace;font-size:11px;line-height:1.5}"
".log-line{padding:2px 6px;border-radius:3px;word-break:break-all;"
"margin-bottom:1px;white-space:pre-wrap}"
".log-line.log-info{color:#3fb950}"
".log-line.log-warn{color:#d29922;background:#d2992210}"
".log-line.log-err{color:#f85149;background:#f8514915}"
".log-line.log-dbg{color:#6e7681}"
".log-empty{color:var(--muted);text-align:center;padding:40px 0;font-size:13px}"
"</style></head><body>"
"<h1>PS5 Download Manager</h1>"
"<div class='tabs'>"
"<button id='tab-downloads' class='tab active'"
" onclick='switchTab(\"downloads\")'>Downloads</button>"
"<button id='tab-log' class='tab'"
" onclick='switchTab(\"log\")'>Log</button>"
"</div>"
"<div id='downloads-view'>"
"<div class='form'>"
"<input id='url' type='url' placeholder='Paste direct download URL'"
" autocomplete='off'>"
"<input id='filename' type='text' placeholder='Filename (optional)'"
" autocomplete='off'>"
"<select id='parallel'>"
"<option value='1'>Single connection</option>"
"<option value='2'>2 parallel</option>"
"<option value='4' selected>4 parallel (recommended)</option>"
"</select>"
"<button onclick='addDownload()'>Add Download</button></div>"
"<div id='tasks'><p class='empty'>No downloads yet.</p></div>"
"</div>"
"<div id='log-view' style='display:none'>"
"<div class='log-toolbar'>"
"<div class='log-filters'>"
"<button id='filter-info' class='log-filter log-filter-info active'"
" onclick='toggleFilter(\"INFO\")'>INFO</button>"
"<button id='filter-warn' class='log-filter log-filter-warn active'"
" onclick='toggleFilter(\"WARN\")'>WARN</button>"
"<button id='filter-error' class='log-filter log-filter-error active'"
" onclick='toggleFilter(\"ERROR\")'>ERROR</button>"
"<button id='filter-debug' class='log-filter log-filter-debug'"
" onclick='toggleFilter(\"DEBUG\")'>DEBUG</button>"
"</div>"
"<div class='export-menu'>"
"<button class='export-btn' onclick='toggleExportMenu()'>Export</button>"
"<div id='export-dropdown' class='export-dropdown' style='display:none'>"
"<button onclick='exportLog(\"ERROR\")'>Errors only</button>"
"<button onclick='exportLog(\"WARN\")'>Warnings only</button>"
"<button onclick='exportLog(\"INFO\")'>Info only</button>"
"<button onclick='exportLog(\"DEBUG\")'>Debug only</button>"
"<hr>"
"<button onclick='exportLog(\"ERROR,WARN\")'>Errors + Warnings</button>"
"<button onclick='exportLog(\"CURRENT\")'>Current filter</button>"
"<button onclick='exportLog(\"ALL\")'>All logs</button>"
"</div>"
"</div>"
"</div>"
"<div id='log-content'><div class='log-empty'>Loading...</div></div>"
"</div>"
"<script>"
"let currentTab='downloads';"
"let logFilters={INFO:true,WARN:true,ERROR:true,DEBUG:false};"
"let logLastText='';"
"let logFirstFetch=true;"
"let logPollTimer=null;"
"let exportMenuOpen=false;"
"function switchTab(tab){"
"currentTab=tab;"
"document.getElementById('downloads-view').style.display="
"tab==='downloads'?'block':'none';"
"document.getElementById('log-view').style.display="
"tab==='log'?'block':'none';"
"document.getElementById('tab-downloads').classList.toggle('active',"
"tab==='downloads');"
"document.getElementById('tab-log').classList.toggle('active',"
"tab==='log');"
"if(tab==='log'){"
"fetchLog();"
"if(!logPollTimer)logPollTimer=setInterval(fetchLog,2000)"
"}else{"
"if(logPollTimer){clearInterval(logPollTimer);logPollTimer=null}"
"}"
"}"
"async function fetchLog(){"
"try{"
"const r=await fetch('/api/log/tail?n=300');"
"const text=await r.text();"
"if(text!==logLastText||logFirstFetch){"
"logLastText=text;logFirstFetch=false;renderLog(text)"
"}"
"}catch(e){}"
"}"
"function escHtml(s){"
"return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;')"
"}"
"function detectLevel(line){"
"if(line.includes('] ERR ')||line.includes(' ERR '))return 'ERROR';"
"if(line.includes('] WRN ')||line.includes(' WRN '))return 'WARN';"
"if(line.includes('] DBG ')||line.includes(' DBG '))return 'DEBUG';"
"return 'INFO';"
"}"
"function renderLog(text){"
"const c=document.getElementById('log-content');"
"const autoScroll=c.scrollHeight-c.scrollTop-c.clientHeight<80;"
"const lines=text.split('\\n').filter(l=>l.trim());"
"let html='';let count=0;"
"for(const line of lines){"
"const level=detectLevel(line);"
"if(!logFilters[level])continue;"
"const cls=level==='ERROR'?'log-err':level==='WARN'?'log-warn':"
"level==='DEBUG'?'log-dbg':'log-info';"
"html+='<div class=\"log-line '+cls+'\">'+escHtml(line)+'</div>';"
"count++"
"}"
"if(count===0){"
"c.innerHTML='<div class=\"log-empty\">No matching log entries</div>'"
"}else{"
"c.innerHTML=html;"
"if(autoScroll)c.scrollTop=c.scrollHeight"
"}"
"}"
"function toggleFilter(level){"
"logFilters[level]=!logFilters[level];"
"const id='filter-'+level.toLowerCase();"
"document.getElementById(id).classList.toggle('active',logFilters[level]);"
"if(logLastText)renderLog(logLastText)"
"}"
"function toggleExportMenu(){"
"exportMenuOpen=!exportMenuOpen;"
"const dd=document.getElementById('export-dropdown');"
"if(dd)dd.style.display=exportMenuOpen?'block':'none'"
"}"
"function exportLog(mode){"
"if(!logLastText){toggleExportMenu();return}"
"const lines=logLastText.split('\\n').filter(l=>l.trim());"
"let filtered=lines;"
"if(mode==='ALL'){}"
"else if(mode==='CURRENT'){"
"filtered=lines.filter(line=>logFilters[detectLevel(line)])"
"}else if(mode.includes(',')){"
"const levels=mode.split(',');"
"filtered=lines.filter(line=>levels.includes(detectLevel(line)))"
"}else{"
"filtered=lines.filter(line=>detectLevel(line)===mode)"
"}"
"if(!filtered.length){toggleExportMenu();return}"
"try{"
"const content=filtered.join('\\n');"
"const blob=new Blob([content],{type:'text/plain'});"
"const url=URL.createObjectURL(blob);"
"const a=document.createElement('a');"
"a.href=url;"
"const ts=new Date().toISOString().slice(0,19).replace(/[:T]/g,'-');"
"a.download='dlm-'+mode.replace(/,/g,'_').toLowerCase()+'-'+ts+'.log';"
"document.body.appendChild(a);"
"a.click();"
"document.body.removeChild(a);"
"setTimeout(function(){URL.revokeObjectURL(url)},1000)"
"}catch(e){alert('Export failed: '+e)}"
"toggleExportMenu()"
"}"
"document.addEventListener('click',function(e){"
"if(!e.target.closest('.export-menu')){"
"exportMenuOpen=false;"
"const dd=document.getElementById('export-dropdown');"
"if(dd)dd.style.display='none'"
"}"
"});"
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
"function fmtEta(sec){"
"if(!sec||sec<=0)return '';"
"if(sec<60)return Math.round(sec)+'s';"
"if(sec<3600)return Math.floor(sec/60)+'m '+Math.round(sec%60)+'s';"
"return Math.floor(sec/3600)+'h '+Math.floor((sec%3600)/60)+'m'"
"}"
"function poll(){"
"fetch('/api/status').then(r=>r.json()).then(tasks=>{"
"const el=document.getElementById('tasks');"
"if(!tasks.length){el.innerHTML='<p class=\"empty\">No downloads yet.</p>';"
"return}"
"el.innerHTML=tasks.map(t=>{"
"const p=t.percentage||0;"
"const sp=t.speed_kbps>1024?(t.speed_kbps/1024).toFixed(1)+' MB/s':"
"t.speed_kbps.toFixed(0)+' KB/s';"
"const eta=t.status==='downloading'?fmtEta(t.eta_sec):'';"
"let b='';"
"if(t.status==='downloading')b=`<button class='btn pause'"
" onclick='action(${t.id}, \"pause\")'>Pause</button>"
"<button class='btn cancel' onclick='action(${t.id}, \"cancel\")'>"
"Cancel</button>`;"
"else if(t.status==='paused'||t.status==='queued')b=`<button class='btn resume'"
" onclick='action(${t.id}, \"resume\")'>Resume</button>"
"<button class='btn cancel' onclick='action(${t.id}, \"cancel\")'>"
"Cancel</button>`;"
"else if(t.status==='error')b=`<button class='btn resume'"
" onclick='action(${t.id}, \"resume\")'>Retry</button>"
"<button class='btn cancel' onclick='action(${t.id}, \"cancel\")'>"
"Remove</button>`;"
"else b=`<button class='btn cancel'"
" onclick='action(${t.id}, \"cancel\")'>Remove</button>`;"
"return `<div class='task'><div class='task-head'>"
"<span class='fname'>${t.filename}</span>"
"<span class='status ${t.status}'>${t.status}</span></div>"
"<div class='progress'><div class='bar' style='width:${p}%'></div></div>"
"<div class='meta'><span>${fmt(t.downloaded_bytes)} / "
"${fmt(t.total_bytes)}</span>"
"<span>${t.status==='downloading'?sp+(eta?' · ETA '+eta:''):''}</span></div>"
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

static void handle_log_tail(int fd, const char *params) {
    char n_s[16] = {0};
    int lines = 200;
    if (parse_query_param(params, "n", n_s, sizeof(n_s))) {
        lines = atoi(n_s);
        if (lines < 10) lines = 10;
        if (lines > 2000) lines = 2000;
    }
    FILE *lf = fopen(LOG_FILE, "r");
    if (!lf) {
        send_response(fd, 200, "text/plain; charset=utf-8", "(no log yet)");
        return;
    }
    fseek(lf, 0, SEEK_END);
    long fsize = ftell(lf);
    long read_size = (long)lines * 220;
    if (read_size > fsize) read_size = fsize;
    if (read_size > 600000) read_size = 600000;
    long start = fsize - read_size;
    if (start < 0) start = 0;
    fseek(lf, start, SEEK_SET);
    char *lbuf = malloc(read_size + 1);
    if (!lbuf) {
        fclose(lf);
        send_response(fd, 500, "text/plain", "oom");
        return;
    }
    size_t ln = fread(lbuf, 1, read_size, lf);
    lbuf[ln] = '\0';
    fclose(lf);
    if (start > 0) {
        char *nl = strchr(lbuf, '\n');
        if (nl && nl[1]) memmove(lbuf, nl + 1, strlen(nl + 1) + 1);
    }
    int line_count = 0;
    for (char *p = lbuf; *p; p++) if (*p == '\n') line_count++;
    char *send_ptr = lbuf;
    if (line_count > lines) {
        int skip = line_count - lines;
        char *p = lbuf;
        while (skip > 0 && *p) {
            if (*p == '\n') skip--;
            p++;
        }
        send_ptr = p;
    }
    send_response(fd, 200, "text/plain; charset=utf-8", send_ptr);
    free(lbuf);
}

/* ------------------------------------------------------------------ */
/* Connection thread                                                   */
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
            if (time(NULL) - start > 8) break;
        }
        if (time(NULL) - start > 6) break;
    }
    return total;
}

static void *connection_thread(void *arg) {
    if (!arg) return NULL;
    int fd = *(int *)arg;
    free(arg);
    struct timeval tv = { .tv_sec = 6, .tv_usec = 0 };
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

    if (strcmp(path, "/api/status") != 0 && strcmp(path, "/api/ping") != 0 &&
        strcmp(path, "/api/log/tail") != 0) {
        LOG_DEBUG("HTTP: %s %s", method, path);
    }

    if (strcmp(path, "/") == 0) {
        send_response(fd, 200, "text/html; charset=utf-8", WEB_UI);
    } else if (strcmp(path, "/api/status") == 0) {
        char *json = malloc(65536);
        if (json) {
            build_status_json(json, 65536);
            send_response(fd, 200, "application/json", json);
            free(json);
        } else send_response(fd, 500, "text/plain", "oom");
    } else if (strcmp(path, "/api/add") == 0) {
        if (strcmp(method, "POST") == 0) {
            const char *body = strstr(req, "\r\n\r\n");
            handle_add(fd, body ? body + 4 : "");
        } else handle_add(fd, query);
    } else if (strcmp(path, "/api/action") == 0) {
        handle_action_req(fd, query);
    } else if (strcmp(path, "/api/log/tail") == 0) {
        handle_log_tail(fd, query);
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

static int setup_listen_socket(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        LOG_ERROR("SOCK: socket err=%d", errno);
        return -1;
    }
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(HTTP_PORT);
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        LOG_ERROR("SOCK: bind err=%d", errno);
        close(fd);
        return -1;
    }
    if (listen(fd, 16) < 0) {
        LOG_ERROR("SOCK: listen err=%d", errno);
        close(fd);
        return -1;
    }
    return fd;
}

static void log_status(void) {
    pthread_mutex_lock(&g_tasks_mutex);
    int active = 0, paused = 0, completed = 0, error = 0, queued = 0;
    for (int i = 0; i < g_task_count; i++) {
        download_task_t *t = &g_tasks[i];
        if (t->status == TASK_DOWNLOADING) {
            active++;
            long long dl = __atomic_load_n(&t->downloaded_bytes, __ATOMIC_RELAXED);
            double pct = t->total_bytes > 0 ? 100.0 * (double)dl / (double)t->total_bytes : 0.0;
            char b1[32], b2[32];
            LOG_DEBUG("STATUS TASK-%d: %s/%s (%.1f%%) %.0fKB/s",
                      t->id, fmt_size(dl, b1, sizeof(b1)),
                      fmt_size(t->total_bytes, b2, sizeof(b2)), pct, t->speed_kbps);
        } else if (t->status == TASK_PAUSED) paused++;
        else if (t->status == TASK_COMPLETED) completed++;
        else if (t->status == TASK_ERROR) error++;
        else if (t->status == TASK_QUEUED) queued++;
    }
    if (active > 0 || paused > 0 || error > 0 || queued > 0) {
        LOG_INFO("STATUS: active=%d queued=%d paused=%d completed=%d error=%d",
                 active, queued, paused, completed, error);
    }
    pthread_mutex_unlock(&g_tasks_mutex);
}

static void cleanup_orphaned_meta(void) {
    DIR *d = opendir(DOWNLOAD_DIR);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        size_t len = strlen(de->d_name);
        if (len > 5 && strcmp(de->d_name + len - 5, ".meta") == 0) {
            char meta_full[600];
            snprintf(meta_full, sizeof(meta_full), "%s/%s", DOWNLOAD_DIR, de->d_name);
            char data_name[512];
            snprintf(data_name, sizeof(data_name), "%s", de->d_name);
            data_name[len - 5] = '\0';
            char data_full[600];
            snprintf(data_full, sizeof(data_full), "%s/%s", DOWNLOAD_DIR, data_name);
            struct stat st;
            if (stat(data_full, &st) != 0) {
                unlink(meta_full);
                LOG_INFO("CLEANUP: removed orphaned meta %s", de->d_name);
            }
        }
    }
    closedir(d);
}

/* ------------------------------------------------------------------ */
/* Main                                                                */
/* ------------------------------------------------------------------ */
int main(void) {
    signal(SIGPIPE, SIG_IGN);
    LOG_INFO("==================");
    LOG_INFO("DLM START (final) pid=%d", getpid());
    LOG_INFO("CONFIG: PORT=%d MAX_TASKS=%d MAX_PARALLEL=%d MAX_ACTIVE=%d "
             "PARALLEL_THRESHOLD=%lld",
             HTTP_PORT, MAX_TASKS, MAX_PARALLEL, MAX_ACTIVE_DOWNLOADS, PARALLEL_THRESHOLD);

    if (mkdir(DOWNLOAD_DIR, 0755) != 0 && errno != EEXIST)
        LOG_ERROR("INIT: mkdir err=%d", errno);

    cleanup_orphaned_meta();

    char ips[256] = {0};
    get_local_ips(ips, sizeof(ips));
    LOG_INFO("INIT: IPs=%s", ips);

    int listen_fd = setup_listen_socket();
    if (listen_fd < 0) {
        LOG_ERROR("INIT: listen failed");
        ps5_notify("DLM: socket setup failed");
        return 1;
    }
    LOG_INFO("INIT: server listening port=%d fd=%d", HTTP_PORT, listen_fd);
    ps5_notify("PS5 Download Manager\nhttp://%s:%d", ips, HTTP_PORT);

    int loop_count = 0;
    int accept_err_count = 0;
    for (;;) {
        if (listen_fd < 0) {
            LOG_WARN("SOCK: invalid fd, retry in 3s");
            sleep(3);
            listen_fd = setup_listen_socket();
            if (listen_fd < 0) continue;
            LOG_INFO("SOCK: recreated fd=%d", listen_fd);
            accept_err_count = 0;
        }
        loop_count++;
        struct pollfd pfd = { .fd = listen_fd, .events = POLLIN, .revents = 0 };
        int pret = poll(&pfd, 1, 5000);
        if (pret == 0) {
            if (loop_count % 12 == 0) {
                log_status();
                try_start_queued();
            }
            continue;
        }
        if (pret < 0) {
            int e = errno;
            if (e == EINTR) continue;
            LOG_WARN("SOCK: poll err=%d", e);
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
            if (accept_err_count <= 3)
                LOG_WARN("SOCK: accept err=%d count=%d", e, accept_err_count);
            if (accept_err_count >= 3) {
                LOG_WARN("SOCK: recreating after %d errors", accept_err_count);
                close(listen_fd);
                listen_fd = -1;
                sleep(1);
                listen_fd = setup_listen_socket();
                if (listen_fd < 0) LOG_ERROR("SOCK: recreate failed");
                else {
                    LOG_INFO("SOCK: recreated fd=%d", listen_fd);
                    accept_err_count = 0;
                }
            } else usleep(100000);
            continue;
        }
        accept_err_count = 0;
        int *pfd_ptr = malloc(sizeof(int));
        if (!pfd_ptr) { close(client_fd); continue; }
        *pfd_ptr = client_fd;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_attr_setstacksize(&attr, 384 * 1024);
        pthread_t t;
        int pret2 = pthread_create(&t, &attr, connection_thread, pfd_ptr);
        pthread_attr_destroy(&attr);
        if (pret2 != 0) {
            LOG_ERROR("SOCK: connection pthread failed %d", pret2);
            free(pfd_ptr);
            close(client_fd);
        }
    }
}
