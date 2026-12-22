/*
 * PS5 Download Manager Payload - thread-diagnostic version
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <ctype.h>
#include <signal.h>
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
    task_status_t status;
    pthread_t thread;
    volatile int thread_running, cancel_flag, pause_flag;
    long long downloaded_bytes, total_bytes;
    double speed_kbps;
    time_t last_update;
    long long last_bytes;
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
static void json_escape(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 2 < dst_size; i++) {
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
    if (dst[0] == '\0') snprintf(dst, dst_size, "download.bin");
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
/* Lazy curl init                                                      */
/* ------------------------------------------------------------------ */
static pthread_once_t g_curl_once = PTHREAD_ONCE_INIT;
static int g_curl_init_result = -1;

static void curl_init_once(void) {
    dlm_log("curl_global_init starting...");
    g_curl_init_result = (int)curl_global_init(CURL_GLOBAL_DEFAULT);
    dlm_log("curl_global_init result=%d", g_curl_init_result);
}

/* ------------------------------------------------------------------ */
/* libcurl callbacks                                                   */
/* ------------------------------------------------------------------ */
static size_t write_cb(char *ptr, size_t size, size_t nmemb, void *userdata) {
    download_task_t *task = (download_task_t *)userdata;
    size_t realsize = size * nmemb;
    size_t written = fwrite(ptr, 1, realsize, task->fp);
    if (written != realsize) return 0;
    pthread_mutex_lock(&g_tasks_mutex);
    task->downloaded_bytes += (long long)written;
    pthread_mutex_unlock(&g_tasks_mutex);
    return written;
}

static int progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
                       curl_off_t ultotal, curl_off_t ulnow) {
    (void)dlnow; (void)ultotal; (void)ulnow;
    download_task_t *task = (download_task_t *)clientp;
    if (task->cancel_flag || task->pause_flag) return 1;
    pthread_mutex_lock(&g_tasks_mutex);
    if (dltotal > 0) task->total_bytes = (long long)dltotal;
    time_t now = time(NULL);
    if (now > task->last_update) {
        double elapsed = difftime(now, task->last_update);
        if (elapsed >= 1.0) {
            long long delta = task->downloaded_bytes - task->last_bytes;
            task->speed_kbps = (delta / elapsed) / 1024.0;
            task->last_bytes = task->downloaded_bytes;
            task->last_update = now;
        }
    }
    pthread_mutex_unlock(&g_tasks_mutex);
    return 0;
}

/* ------------------------------------------------------------------ */
/* Download worker                                                     */
/* ------------------------------------------------------------------ */
static void *download_worker(void *arg) {
    download_task_t *task = (download_task_t *)arg;
    dlm_log("download_worker started id=%d", task->id);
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
        struct stat st;
        long long existing = 0;
        if (stat(task->filepath, &st) == 0) existing = (long long)st.st_size;
        task->downloaded_bytes = existing;
        task->last_bytes = existing;
        task->last_update = time(NULL);
        task->speed_kbps = 0.0;
        task->fp = fopen(task->filepath, "ab");
        if (!task->fp) {
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_ERROR;
            pthread_mutex_unlock(&g_tasks_mutex);
            break;
        }
        task->curl = curl_easy_init();
        if (!task->curl) {
            fclose(task->fp); task->fp = NULL;
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_ERROR;
            pthread_mutex_unlock(&g_tasks_mutex);
            break;
        }
        curl_easy_setopt(task->curl, CURLOPT_URL, task->url);
        curl_easy_setopt(task->curl, CURLOPT_FOLLOWLOCATION, 1L);
        curl_easy_setopt(task->curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(task->curl, CURLOPT_SSL_VERIFYHOST, 0L);
        curl_easy_setopt(task->curl, CURLOPT_WRITEFUNCTION, write_cb);
        curl_easy_setopt(task->curl, CURLOPT_WRITEDATA, task);
        curl_easy_setopt(task->curl, CURLOPT_XFERINFOFUNCTION, progress_cb);
        curl_easy_setopt(task->curl, CURLOPT_XFERINFODATA, task);
        curl_easy_setopt(task->curl, CURLOPT_NOPROGRESS, 0L);
        curl_easy_setopt(task->curl, CURLOPT_RESUME_FROM_LARGE, (curl_off_t)existing);
        curl_easy_setopt(task->curl, CURLOPT_USERAGENT, "PS5-DownloadManager/1.0");
        curl_easy_setopt(task->curl, CURLOPT_CONNECTTIMEOUT, 30L);
        curl_easy_setopt(task->curl, CURLOPT_LOW_SPEED_LIMIT, 1024L);
        curl_easy_setopt(task->curl, CURLOPT_LOW_SPEED_TIME, 60L);
        curl_easy_setopt(task->curl, CURLOPT_FAILONERROR, 0L);
        CURLcode res = curl_easy_perform(task->curl);
        long http_code = 0;
        curl_easy_getinfo(task->curl, CURLINFO_RESPONSE_CODE, &http_code);
        curl_easy_cleanup(task->curl);
        task->curl = NULL;
        fclose(task->fp);
        task->fp = NULL;
        if (res == CURLE_OK && http_code >= 200 && http_code < 300) {
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_COMPLETED;
            task->speed_kbps = 0.0;
            task->total_bytes = task->downloaded_bytes;
            pthread_mutex_unlock(&g_tasks_mutex);
            ps5_notify("Download complete: %s", task->filename);
            break;
        }
        if (res == CURLE_ABORTED_BY_CALLBACK) {
            if (task->cancel_flag) {
                unlink(task->filepath);
                pthread_mutex_lock(&g_tasks_mutex);
                task->status = TASK_CANCELLED;
                task->downloaded_bytes = 0;
                task->total_bytes = 0;
                task->speed_kbps = 0.0;
                pthread_mutex_unlock(&g_tasks_mutex);
                break;
            }
            continue;
        }
        pthread_mutex_lock(&g_tasks_mutex);
        task->status = TASK_ERROR; task->speed_kbps = 0.0;
        pthread_mutex_unlock(&g_tasks_mutex);
        ps5_notify("Download error (%d): %s", (int)res, task->filename);
        break;
    }
    task->thread_running = 0;
    dlm_log("download_worker ended id=%d", task->id);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Task control                                                        */
/* ------------------------------------------------------------------ */
static int add_download_task(const char *url, const char *filename) {
    pthread_once(&g_curl_once, curl_init_once);
    if (g_curl_init_result != 0) {
        dlm_log("curl_global_init failed, aborting add");
        return -1;
    }
    pthread_mutex_lock(&g_tasks_mutex);
    if (g_task_count >= MAX_TASKS) {
        pthread_mutex_unlock(&g_tasks_mutex);
        return -1;
    }
    download_task_t *t = &g_tasks[g_task_count];
    memset(t, 0, sizeof(*t));
    t->id = g_next_id++;
    snprintf(t->url, sizeof(t->url), "%s", url);
    char safe[256];
    if (filename && filename[0] != '\0') sanitize_filename(filename, safe, sizeof(safe));
    else extract_filename_from_url(url, safe, sizeof(safe));
    snprintf(t->filename, sizeof(t->filename), "%s", safe);
    snprintf(t->filepath, sizeof(t->filepath), "%s/%s", DOWNLOAD_DIR, t->filename);
    t->status = TASK_DOWNLOADING;
    t->thread_running = 1;
    g_task_count++;
    int id = t->id;
    pthread_mutex_unlock(&g_tasks_mutex);

    /* Use explicit stack size for download thread */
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
            t->pause_flag = 0; t->cancel_flag = 0;
            if (!t->thread_running) {
                t->status = TASK_DOWNLOADING; t->thread_running = 1;
                pthread_attr_t attr;
                pthread_attr_init(&attr);
                pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
                pthread_attr_setstacksize(&attr, 1024 * 1024);
                pthread_create(&t->thread, &attr, download_worker, t);
                pthread_attr_destroy(&attr);
            } else t->status = TASK_DOWNLOADING;
        }
    } else if (strcmp(cmd, "cancel") == 0) {
        if (t->status == TASK_COMPLETED || t->status == TASK_ERROR ||
            t->status == TASK_CANCELLED) {
            unlink(t->filepath);
            t->status = TASK_CANCELLED;
            t->downloaded_bytes = 0; t->total_bytes = 0;
        } else { t->cancel_flag = 1; t->pause_flag = 0; }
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
        double pct = (t->total_bytes > 0)
            ? (100.0 * (double)t->downloaded_bytes / (double)t->total_bytes) : 0.0;
        off += snprintf(buf + off, bufsize - off,
            "%s{\"id\":%d,\"filename\":\"%s\",\"status\":\"%s\","
            "\"downloaded_bytes\":%lld,\"total_bytes\":%lld,"
            "\"percentage\":%.1f,\"speed_kbps\":%.1f}",
            first ? "" : ",", t->id, esc, status_str(t->status),
            t->downloaded_bytes, t->total_bytes, pct, t->speed_kbps);
        first = 0;
    }
    off += snprintf(buf + off, bufsize - off, "]");
    pthread_mutex_unlock(&g_tasks_mutex);
}

/* ------------------------------------------------------------------ */
/* Web UI                                                              */
/* ------------------------------------------------------------------ */
static const char WEB_UI[] =
"<!DOCTYPE html><html><head><meta charset='utf-8'>"
"<meta name='viewport' content='width=device-width,initial-scale=1'>"
"<title>PS5 DM</title><style>"
":root{--bg:#0b0f14;--card:#151b23;--fg:#e6edf3;--muted:#8b949e;"
"--accent:#2f81f7;--ok:#3fb950;--warn:#d29922;--err:#f85149}"
"*{box-sizing:border-box;margin:0;padding:0}"
"body{background:var(--bg);color:var(--fg);font-family:sans-serif;"
"padding:12px;font-size:15px}"
"h1{font-size:1.25rem;margin-bottom:12px}"
".form{display:flex;flex-direction:column;gap:8px;margin-bottom:16px}"
"input{background:var(--card);border:1px solid #30363d;color:var(--fg);"
"padding:12px;border-radius:8px;font-size:15px;width:100%}"
"button{background:var(--accent);color:#fff;border:none;padding:12px;"
"border-radius:8px;font-size:15px;font-weight:600;cursor:pointer;width:100%}"
".task{background:var(--card);border:1px solid #21262d;border-radius:12px;"
"padding:12px;margin-bottom:10px}"
".task-head{display:flex;justify-content:space-between;gap:8px;margin-bottom:8px}"
".fname{font-weight:600;word-break:break-all}"
".status{font-size:.75rem;text-transform:uppercase;padding:2px 8px;"
"border-radius:999px;background:#21262d}"
".status.downloading{color:var(--accent)}"
".status.completed{color:var(--ok)}"
".status.paused{color:var(--warn)}"
".status.error{color:var(--err)}"
".progress{height:8px;background:#21262d;border-radius:4px;overflow:hidden;"
"margin-bottom:6px}"
".bar{height:100%;background:var(--accent);border-radius:4px;transition:width .3s}"
".meta{display:flex;justify-content:space-between;font-size:.8rem;"
"color:var(--muted);margin-bottom:8px}"
".btns{display:flex;gap:8px}"
".btn{width:auto;flex:1;padding:8px;font-size:.85rem;border-radius:6px}"
".btn.pause{background:#30363d;color:var(--fg)}"
".btn.resume{background:var(--ok)}"
".btn.cancel{background:#3d1f1f;color:var(--err)}"
".empty{color:var(--muted);text-align:center;padding:32px 0}"
"</style></head><body>"
"<h1>PS5 Download Manager</h1>"
"<div class='form'>"
"<input id='url' type='url' placeholder='Direct URL'>"
"<input id='filename' placeholder='Filename (optional)'>"
"<button onclick='addDownload()'>Add Download</button></div>"
"<div id='tasks'><p class='empty'>No downloads.</p></div>"
"<script>"
"function addDownload(){"
"const u=document.getElementById('url').value.trim();"
"const f=document.getElementById('filename').value.trim();"
"if(!u)return;"
"const b='url='+encodeURIComponent(u)+'&filename='+encodeURIComponent(f);"
"fetch('/api/add',{method:'POST',headers:{'Content-Type':"
"'application/x-www-form-urlencoded'},body:b}).then(poll);"
"document.getElementById('url').value='';document.getElementById('filename').value='';"
"}"
"function action(id,c){fetch('/api/action?id='+id+'&cmd='+c).then(poll)}"
"function fmt(b){if(!b)return '0 B';const k=1024,s=['B','KB','MB','GB'];"
"const i=Math.floor(Math.log(b)/Math.log(k));"
"return (b/Math.pow(k,i)).toFixed(1)+' '+s[i]}"
"function poll(){"
"fetch('/api/status').then(r=>r.json()).then(ts=>{"
"const el=document.getElementById('tasks');"
"if(!ts.length){el.innerHTML='<p class=empty>No downloads.</p>';return}"
"el.innerHTML=ts.map(t=>{"
"const p=t.percentage||0;"
"const sp=t.speed_kbps>1024?(t.speed_kbps/1024).toFixed(1)+' MB/s':"
"t.speed_kbps.toFixed(0)+' KB/s';"
"let b='';"
"if(t.status==='downloading')b=`<button class='btn pause'"
"onclick='action(${t.id},\"pause\")'>Pause</button>"
"<button class='btn cancel' onclick='action(${t.id},\"cancel\")'>Cancel</button>`;"
"else if(t.status==='paused')b=`<button class='btn resume'"
"onclick='action(${t.id},\"resume\")'>Resume</button>"
"<button class='btn cancel' onclick='action(${t.id},\"cancel\")'>Cancel</button>`;"
"else b=`<button class='btn cancel' onclick='action(${t.id},\"cancel\")'>"
"Remove</button>`;"
"return `<div class=task><div class=task-head>"
"<span class=fname>${t.filename}</span>"
"<span class='status ${t.status}'>${t.status}</span></div>"
"<div class=progress><div class=bar style='width:${p}%'></div></div>"
"<div class=meta><span>${fmt(t.downloaded_bytes)} / ${fmt(t.total_bytes)}</span>"
"<span>${t.status==='downloading'?sp:''}</span></div>"
"<div class=btns>${b}</div></div>`"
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
    char url_enc[2048] = {0}, fn_enc[512] = {0};
    char url[2048] = {0}, filename[256] = {0};
    if (!parse_query_param(params, "url", url_enc, sizeof(url_enc))) {
        send_response(fd, 400, "application/json", "{\"error\":\"missing url\"}");
        return;
    }
    parse_query_param(params, "filename", fn_enc, sizeof(fn_enc));
    url_decode(url_enc, url, sizeof(url));
    url_decode(fn_enc, filename, sizeof(filename));
    int id = add_download_task(url, filename);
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
/* Connection thread - heap-allocated buffer, detailed logging        */
/* ------------------------------------------------------------------ */
static void *connection_thread(void *arg) {
    dlm_log("THREAD: entered (arg=%p)", arg);
    if (!arg) { dlm_log("THREAD: arg is NULL!"); return NULL; }
    int fd = *(int *)arg;
    dlm_log("THREAD: fd=%d", fd);
    free(arg);
    dlm_log("THREAD: arg freed");

    struct timeval tv = { .tv_sec = 5, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    char *req = malloc(16384);
    if (!req) { dlm_log("THREAD: malloc req failed"); close(fd); return NULL; }

    ssize_t n = recv(fd, req, 16383, 0);
    if (n <= 0) {
        dlm_log("THREAD: recv failed n=%zd errno=%d", n, errno);
        free(req); close(fd); return NULL;
    }
    req[n] = '\0';
    dlm_log("THREAD: got %zd bytes", n);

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
    dlm_log("REQ: %s %s", method, path);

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
    dlm_log("THREAD: done fd=%d", fd);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Self-test thread                                                    */
/* ------------------------------------------------------------------ */
static void *self_test_thread(void *arg) {
    (void)arg;
    dlm_log("SELF-TEST: thread is running!");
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
/* Main                                                                */
/* ------------------------------------------------------------------ */
int main(void) {
    signal(SIGPIPE, SIG_IGN);

    dlm_log("====================================");
    dlm_log("DLM START (pid=%d)", getpid());
    ps5_notify("DLM: 1-boot");

    if (mkdir(DOWNLOAD_DIR, 0755) != 0 && errno != EEXIST) {
        dlm_log("mkdir fail err=%d", errno);
    }
    ps5_notify("DLM: 2-mkdir");

    char ips[256] = {0};
    get_local_ips(ips, sizeof(ips));
    dlm_log("IPs: %s", ips);
    ps5_notify("DLM: 3-ip=%s", ips);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        dlm_log("socket fail err=%d", errno);
        ps5_notify("DLM: socket err=%d", errno);
        return 1;
    }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(HTTP_PORT);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        dlm_log("bind fail err=%d", errno);
        ps5_notify("DLM: bind err=%d", errno);
        close(listen_fd);
        return 1;
    }

    if (listen(listen_fd, 16) < 0) {
        dlm_log("listen fail err=%d", errno);
        ps5_notify("DLM: listen err=%d", errno);
        close(listen_fd);
        return 1;
    }

    dlm_log("server listening on port %d", HTTP_PORT);
    ps5_notify("DLM: 4-ready http://%s:%d", ips, HTTP_PORT);

    /* --------- PTHREAD SELF-TEST --------- */
    dlm_log("SELF-TEST: starting pthread test...");
    pthread_t self_t;
    int self_ret = pthread_create(&self_t, NULL, self_test_thread, NULL);
    dlm_log("SELF-TEST: pthread_create returned %d", self_ret);
    if (self_ret == 0) {
        pthread_detach(self_t);
        usleep(500000);  /* give thread 0.5s to run */
        dlm_log("SELF-TEST: done (should have seen 'thread is running' above)");
    } else {
        dlm_log("SELF-TEST: PTHREAD_CREATE FAILED! pthread is broken");
    }
    /* --------- END SELF-TEST --------- */

    ps5_notify("DLM: 5-accept-loop");
    int loop_count = 0;

    for (;;) {
        loop_count++;
        struct pollfd pfd = { .fd = listen_fd, .events = POLLIN, .revents = 0 };
        int pret = poll(&pfd, 1, 5000);
        if (pret == 0) {
            if (loop_count % 6 == 0) dlm_log("heartbeat loop=%d", loop_count);
            continue;
        }
        if (pret < 0) {
            dlm_log("poll err=%d", errno);
            if (errno == EINTR) continue;
            usleep(100000);
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            dlm_log("accept fail err=%d", errno);
            usleep(100000);
            continue;
        }
        char client_ip[32] = "?";
        inet_ntop(AF_INET, &client_addr.sin_addr, client_ip, sizeof(client_ip));
        dlm_log("ACCEPT from %s fd=%d loop=%d", client_ip, client_fd, loop_count);

        int *pfd_ptr = malloc(sizeof(int));
        if (!pfd_ptr) { dlm_log("malloc pfd failed"); close(client_fd); continue; }
        *pfd_ptr = client_fd;
        dlm_log("about to pthread_create (stack=1MB, detached)");

        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_attr_setstacksize(&attr, 1024 * 1024);
        pthread_t t;
        int pret2 = pthread_create(&t, &attr, connection_thread, pfd_ptr);
        pthread_attr_destroy(&attr);
        dlm_log("pthread_create returned %d", pret2);

        if (pret2 != 0) {
            dlm_log("pthread_create FAILED for connection, errno=%d", errno);
            free(pfd_ptr);
            close(client_fd);
        }
        ps5_notify("DLM: accepted from %s", client_ip);
    }
}
