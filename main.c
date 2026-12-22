/*
 * PS5 Download Manager Payload
 * Target: PlayStation 5 (FreeBSD / Prospero), ps5-payload-dev/sdk
 *
 * Builds a threaded HTTP server on port 8080 with an embedded mobile-first
 * web UI and a libcurl download engine supporting pause/resume/cancel.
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
#include <pthread.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <curl/curl.h>

/* ------------------------------------------------------------------ */
/* Config                                                              */
/* ------------------------------------------------------------------ */
/* Change HTTP_PORT below to 9021 if you want a different port */
#define HTTP_PORT 8080

/* ------------------------------------------------------------------ */
/* PS5 native notification                                             */
/* ------------------------------------------------------------------ */
typedef struct {
    char useless1[45];
    char message[3075];
} notify_request_t;

extern int sceKernelSendNotificationRequest(int device, notify_request_t *req,
                                            size_t size, int mode);

static void ps5_notify(const char *fmt, ...) {
    notify_request_t req;
    memset(&req, 0, sizeof(req));
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(req.message, sizeof(req.message), fmt, ap);
    va_end(ap);
    sceKernelSendNotificationRequest(0, &req, sizeof(req), 0);
}

/* ------------------------------------------------------------------ */
/* Download task model                                                 */
/* ------------------------------------------------------------------ */
#define MAX_TASKS 64
#define DOWNLOAD_DIR "/data/ps5_downloads"

typedef enum {
    TASK_QUEUED = 0,
    TASK_DOWNLOADING,
    TASK_PAUSED,
    TASK_COMPLETED,
    TASK_ERROR,
    TASK_CANCELLED
} task_status_t;

typedef struct {
    int id;
    char url[2048];
    char filename[256];
    char filepath[512];
    task_status_t status;

    pthread_t thread;
    volatile int thread_running;
    volatile int cancel_flag;
    volatile int pause_flag;

    long long downloaded_bytes;
    long long total_bytes;
    double speed_kbps;

    time_t last_update;
    long long last_bytes;

    CURL *curl;
    FILE *fp;
} download_task_t;

static download_task_t g_tasks[MAX_TASKS];
static int g_task_count = 0;
static int g_next_id = 1;
static pthread_mutex_t g_tasks_mutex = PTHREAD_MUTEX_INITIALIZER;

static int g_conn_count = 0;
static pthread_mutex_t g_conn_mutex = PTHREAD_MUTEX_INITIALIZER;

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
    for (int i = 0; i < g_task_count; i++) {
        if (g_tasks[i].id == id) return &g_tasks[i];
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Helpers                                                             */
/* ------------------------------------------------------------------ */
static void json_escape(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 2 < dst_size; i++) {
        unsigned char c = (unsigned char)src[i];
        if (c == '"' || c == '\\') {
            dst[j++] = '\\';
            dst[j++] = (char)c;
        } else if (c == '\n') {
            dst[j++] = '\\'; dst[j++] = 'n';
        } else if (c == '\r') {
            dst[j++] = '\\'; dst[j++] = 'r';
        } else if (c == '\t') {
            dst[j++] = '\\'; dst[j++] = 't';
        } else if (c < 0x20) {
            j += snprintf(dst + j, dst_size - j, "\\u%04x", c);
        } else {
            dst[j++] = (char)c;
        }
    }
    dst[j] = '\0';
}

static void url_decode(const char *src, char *dst, size_t dst_size) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 1 < dst_size; i++) {
        if (src[i] == '%' && isxdigit((unsigned char)src[i + 1]) &&
            isxdigit((unsigned char)src[i + 2])) {
            char hex[3] = { src[i + 1], src[i + 2], 0 };
            dst[j++] = (char)strtol(hex, NULL, 16);
            i += 2;
        } else if (src[i] == '+') {
            dst[j++] = ' ';
        } else {
            dst[j++] = src[i];
        }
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
            c == '?' || c == '"' || c == '<' || c == '>' || c == '|') {
            continue;
        }
        if (c == '.' && src[i + 1] == '.') {
            i++;
            continue;
        }
        dst[j++] = (char)c;
    }
    dst[j] = '\0';
    if (dst[0] == '\0') {
        snprintf(dst, dst_size, "download.bin");
    }
}

static void extract_filename_from_url(const char *url,
                                      char *out, size_t out_size) {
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

    while (!task->cancel_flag) {
        if (task->pause_flag) {
            pthread_mutex_lock(&g_tasks_mutex);
            task->status = TASK_PAUSED;
            task->speed_kbps = 0.0;
            pthread_mutex_unlock(&g_tasks_mutex);

            while (task->pause_flag && !task->cancel_flag) {
                usleep(100000);
            }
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
            fclose(task->fp);
            task->fp = NULL;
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
        curl_easy_setopt(task->curl, CURLOPT_RESUME_FROM_LARGE,
                         (curl_off_t)existing);
        curl_easy_setopt(task->curl, CURLOPT_USERAGENT,
                         "PS5-DownloadManager/1.0");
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
        task->status = TASK_ERROR;
        task->speed_kbps = 0.0;
        pthread_mutex_unlock(&g_tasks_mutex);
        ps5_notify("Download error (%d): %s", (int)res, task->filename);
        break;
    }

    task->thread_running = 0;
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Task control                                                       */
/* ------------------------------------------------------------------ */
static int add_download_task(const char *url, const char *filename) {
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
    if (filename && filename[0] != '\0') {
        sanitize_filename(filename, safe, sizeof(safe));
    } else {
        extract_filename_from_url(url, safe, sizeof(safe));
    }
    snprintf(t->filename, sizeof(t->filename), "%s", safe);
    snprintf(t->filepath, sizeof(t->filepath), "%s/%s",
             DOWNLOAD_DIR, t->filename);

    t->status = TASK_DOWNLOADING;
    t->thread_running = 1;
    g_task_count++;
    int id = t->id;

    pthread_mutex_unlock(&g_tasks_mutex);

    if (pthread_create(&t->thread, NULL, download_worker, t) != 0) {
        pthread_mutex_lock(&g_tasks_mutex);
        t->status = TASK_ERROR;
        t->thread_running = 0;
        pthread_mutex_unlock(&g_tasks_mutex);
        return -1;
    }
    pthread_detach(t->thread);
    ps5_notify("Download started: %s", t->filename);
    return id;
}

static void handle_action(int id, const char *cmd) {
    pthread_mutex_lock(&g_tasks_mutex);
    download_task_t *t = find_task_locked(id);
    if (!t) {
        pthread_mutex_unlock(&g_tasks_mutex);
        return;
    }

    if (strcmp(cmd, "pause") == 0) {
        if (t->status == TASK_DOWNLOADING) t->pause_flag = 1;
    } else if (strcmp(cmd, "resume") == 0) {
        if (t->status == TASK_PAUSED || t->status == TASK_ERROR) {
            t->pause_flag = 0;
            t->cancel_flag = 0;
            if (!t->thread_running) {
                t->status = TASK_DOWNLOADING;
                t->thread_running = 1;
                pthread_create(&t->thread, NULL, download_worker, t);
                pthread_detach(t->thread);
            } else {
                t->status = TASK_DOWNLOADING;
            }
        }
    } else if (strcmp(cmd, "cancel") == 0) {
        if (t->status == TASK_COMPLETED || t->status == TASK_ERROR ||
            t->status == TASK_CANCELLED) {
            unlink(t->filepath);
            t->status = TASK_CANCELLED;
            t->downloaded_bytes = 0;
            t->total_bytes = 0;
        } else {
            t->cancel_flag = 1;
            t->pause_flag = 0;
        }
    }

    pthread_mutex_unlock(&g_tasks_mutex);
}

/* ------------------------------------------------------------------ */
/* JSON status                                                        */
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
                     ? (100.0 * (double)t->downloaded_bytes /
                        (double)t->total_bytes)
                     : 0.0;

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
/* Embedded web UI                                                    */
/* ------------------------------------------------------------------ */
static const char WEB_UI[] =
"<!DOCTYPE html>\n"
"<html lang='en'>\n"
"<head>\n"
"<meta charset='utf-8'>\n"
"<meta name='viewport' content='width=device-width,initial-scale=1,"
"maximum-scale=1,user-scalable=no'>\n"
"<title>PS5 Download Manager</title>\n"
"<style>\n"
":root{--bg:#0b0f14;--card:#151b23;--fg:#e6edf3;--muted:#8b949e;"
"--accent:#2f81f7;--ok:#3fb950;--warn:#d29922;--err:#f85149;}\n"
"*{box-sizing:border-box;margin:0;padding:0;}\n"
"body{background:var(--bg);color:var(--fg);font-family:-apple-system,"
"BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;padding:12px;"
"font-size:15px;line-height:1.45;}\n"
"h1{font-size:1.25rem;margin-bottom:12px;letter-spacing:-.02em;}\n"
".form{display:flex;flex-direction:column;gap:8px;margin-bottom:16px;}\n"
"input{background:var(--card);border:1px solid #30363d;color:var(--fg);"
"padding:12px;border-radius:8px;font-size:15px;outline:none;width:100%;}\n"
"input:focus{border-color:var(--accent);}\n"
"button{background:var(--accent);color:#fff;border:none;padding:12px;"
"border-radius:8px;font-size:15px;font-weight:600;cursor:pointer;"
"width:100%;}\n"
"button:active{opacity:.75;}\n"
".task{background:var(--card);border:1px solid #21262d;border-radius:12px;"
"padding:12px;margin-bottom:10px;}\n"
".task-head{display:flex;justify-content:space-between;gap:8px;"
"margin-bottom:8px;}\n"
".fname{font-weight:600;word-break:break-all;font-size:.95rem;}\n"
".status{font-size:.75rem;text-transform:uppercase;letter-spacing:.04em;"
"padding:2px 8px;border-radius:999px;background:#21262d;"
"color:var(--muted);white-space:nowrap;}\n"
".status.downloading{color:var(--accent);}\n"
".status.completed{color:var(--ok);}\n"
".status.paused{color:var(--warn);}\n"
".status.error{color:var(--err);}\n"
".progress{height:8px;background:#21262d;border-radius:4px;overflow:hidden;"
"margin-bottom:6px;}\n"
".bar{height:100%;background:linear-gradient(90deg,var(--accent),"
"#58a6ff);border-radius:4px;transition:width .3s ease;}\n"
".meta{display:flex;justify-content:space-between;font-size:.8rem;"
"color:var(--muted);margin-bottom:8px;}\n"
".btns{display:flex;gap:8px;flex-wrap:wrap;}\n"
".btn{width:auto;flex:1;padding:8px 10px;font-size:.85rem;"
"border-radius:6px;min-width:80px;}\n"
".btn.pause{background:#30363d;color:var(--fg);}\n"
".btn.resume{background:var(--ok);}\n"
".btn.cancel{background:#3d1f1f;color:var(--err);}\n"
".empty{color:var(--muted);text-align:center;padding:32px 0;}\n"
"</style>\n"
"</head>\n"
"<body>\n"
"<h1>PS5 Download Manager</h1>\n"
"<div class='form'>\n"
"<input id='url' type='url' placeholder='Paste direct download URL'"
" autocomplete='off'>\n"
"<input id='filename' type='text' placeholder='Filename (optional)'"
" autocomplete='off'>\n"
"<button onclick='addDownload()'>Add Download</button>\n"
"</div>\n"
"<div id='tasks'><p class='empty'>No downloads yet.</p></div>\n"
"<script>\n"
"function addDownload(){\n"
"const url=document.getElementById('url').value.trim();\n"
"const fn=document.getElementById('filename').value.trim();\n"
"if(!url)return;\n"
"const body='url='+encodeURIComponent(url)+'&filename='+encodeURIComponent(fn);\n"
"fetch('/api/add',{method:'POST',headers:{'Content-Type':"
"'application/x-www-form-urlencoded'},body}).then(poll);\n"
"document.getElementById('url').value='';\n"
"document.getElementById('filename').value='';\n"
"}\n"
"function action(id,cmd){fetch('/api/action?id='+id+'&cmd='+cmd).then(poll);}\n"
"function fmt(b){if(!b)return '0 B';const k=1024,s=['B','KB','MB','GB'];"
"const i=Math.floor(Math.log(b)/Math.log(k));"
"return (b/Math.pow(k,i)).toFixed(1)+' '+s[i];}\n"
"function poll(){\n"
"fetch('/api/status').then(r=>r.json()).then(tasks=>{\n"
"const el=document.getElementById('tasks');\n"
"if(!tasks.length){el.innerHTML='<p class=\"empty\">No downloads yet.</p>';return;}\n"
"el.innerHTML=tasks.map(t=>{\n"
"const p=t.percentage||0;\n"
"const sp=t.speed_kbps>1024?(t.speed_kbps/1024).toFixed(1)+' MB/s':"
"t.speed_kbps.toFixed(0)+' KB/s';\n"
"let b='';\n"
"if(t.status==='downloading')b=`<button class='btn pause'"
" onclick='action(${t.id}, &quot;pause&quot;)'>Pause</button>"
"<button class='btn cancel' onclick='action(${t.id}, &quot;cancel&quot;)'>"
"Cancel</button>`;\n"
"else if(t.status==='paused')b=`<button class='btn resume'"
" onclick='action(${t.id}, &quot;resume&quot;)'>Resume</button>"
"<button class='btn cancel' onclick='action(${t.id}, &quot;cancel&quot;)'>"
"Cancel</button>`;\n"
"else b=`<button class='btn cancel'"
" onclick='action(${t.id}, &quot;cancel&quot;)'>Remove</button>`;\n"
"return `<div class='task'><div class='task-head'>"
"<span class='fname'>${t.filename}</span>"
"<span class='status ${t.status}'>${t.status}</span></div>"
"<div class='progress'><div class='bar' style='width:${p}%'></div></div>"
"<div class='meta'><span>${fmt(t.downloaded_bytes)} / "
"${fmt(t.total_bytes)}</span>"
"<span>${t.status==='downloading'?sp:''}</span></div>"
"<div class='btns'>${b}</div></div>`;\n"
"}).join('');\n"
"}).catch(()=>{});\n"
"}\n"
"poll();setInterval(poll,1500);\n"
"</script>\n"
"</body>\n"
"</html>\n";

/* ------------------------------------------------------------------ */
/* HTTP server                                                        */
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

static void send_response(int fd, int status_code, const char *content_type,
                          const char *body) {
    const char *status_text = "OK";
    if (status_code == 404) status_text = "Not Found";
    else if (status_code == 400) status_text = "Bad Request";
    else if (status_code == 500) status_text = "Internal Server Error";

    char header[512];
    int hlen = snprintf(header, sizeof(header),
        "HTTP/1.1 %d %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "Access-Control-Allow-Origin: *\r\n"
        "\r\n",
        status_code, status_text, content_type, strlen(body));
    if (hlen < 0) return;
    send_all(fd, header, (size_t)hlen);
    send_all(fd, body, strlen(body));
}

static void handle_add_request(int fd, const char *params) {
    char url_enc[2048] = {0}, fn_enc[512] = {0};
    char url[2048] = {0}, filename[256] = {0};

    if (!parse_query_param(params, "url", url_enc, sizeof(url_enc))) {
        send_response(fd, 400, "application/json",
                      "{\"error\":\"missing url\"}");
        return;
    }
    parse_query_param(params, "filename", fn_enc, sizeof(fn_enc));
    url_decode(url_enc, url, sizeof(url));
    url_decode(fn_enc, filename, sizeof(filename));

    int id = add_download_task(url, filename);
    if (id < 0) {
        send_response(fd, 500, "application/json",
                      "{\"error\":\"task limit reached\"}");
        return;
    }
    char resp[128];
    snprintf(resp, sizeof(resp), "{\"id\":%d,\"status\":\"added\"}", id);
    send_response(fd, 200, "application/json", resp);
}

static void handle_action_request(int fd, const char *params) {
    char id_s[32] = {0}, cmd[32] = {0};
    if (!parse_query_param(params, "id", id_s, sizeof(id_s)) ||
        !parse_query_param(params, "cmd", cmd, sizeof(cmd))) {
        send_response(fd, 400, "application/json",
                      "{\"error\":\"missing id or cmd\"}");
        return;
    }
    int id = atoi(id_s);
    handle_action(id, cmd);
    send_response(fd, 200, "application/json", "{\"ok\":true}");
}

static void *connection_thread(void *arg) {
    int fd = *(int *)arg;
    free(arg);

    /* Diagnostic: log first 3 connections */
    pthread_mutex_lock(&g_conn_mutex);
    int my_count = ++g_conn_count;
    pthread_mutex_unlock(&g_conn_mutex);
    if (my_count <= 3) {
        ps5_notify("DLM: request #%d received", my_count);
    }

    /* Prevent thread from hanging forever if client stalls */
    struct timeval tv;
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    char req[16384];
    ssize_t n = recv(fd, req, sizeof(req) - 1, 0);
    if (n <= 0) { close(fd); return NULL; }
    req[n] = '\0';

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
    } else {
        snprintf(path, sizeof(path), "%s", raw_path);
    }

    if (strcmp(path, "/") == 0) {
        send_response(fd, 200, "text/html; charset=utf-8", WEB_UI);
    } else if (strcmp(path, "/api/status") == 0) {
        char json[65536];
        build_status_json(json, sizeof(json));
        send_response(fd, 200, "application/json", json);
    } else if (strcmp(path, "/api/add") == 0) {
        if (strcmp(method, "POST") == 0) {
            const char *body = strstr(req, "\r\n\r\n");
            if (body) body += 4;
            else body = "";
            handle_add_request(fd, body);
        } else {
            handle_add_request(fd, query);
        }
    } else if (strcmp(path, "/api/action") == 0) {
        handle_action_request(fd, query);
    } else if (strcmp(path, "/api/ping") == 0) {
        send_response(fd, 200, "text/plain", "pong");
    } else {
        send_response(fd, 404, "text/plain", "Not Found");
    }

    close(fd);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Network helper: list all active IPv4 addresses                     */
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

        if (count > 0 && pos < out_size - 2) {
            pos += (size_t)snprintf(out + pos, out_size - pos, ", ");
        }
        if (pos < out_size - 32) {
            pos += (size_t)snprintf(out + pos, out_size - pos, "%s", ipstr);
        }
        count++;
    }

    freeifaddrs(ifaddr);
    if (out[0] == '\0') snprintf(out, out_size, "unknown");
}

/* ------------------------------------------------------------------ */
/* Main                                                               */
/* ------------------------------------------------------------------ */
int main(void) {
    ps5_notify("DLM: booting...");

    mkdir(DOWNLOAD_DIR, 0755);
    curl_global_init(CURL_GLOBAL_DEFAULT);

    char ips[256];
    get_local_ips(ips, sizeof(ips));
    ps5_notify("DLM: IPs = %s", ips);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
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
        ps5_notify("DLM: bind err=%d port=%d", errno, HTTP_PORT);
        close(listen_fd);
        return 1;
    }

    if (listen(listen_fd, 16) < 0) {
        ps5_notify("DLM: listen err=%d", errno);
        close(listen_fd);
        return 1;
    }

    ps5_notify("DLM: http://%s:%d", ips, HTTP_PORT);

    for (;;) {
        int client_fd = accept(listen_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            usleep(100000);
            continue;
        }

        int *pfd = malloc(sizeof(int));
        if (!pfd) { close(client_fd); continue; }
        *pfd = client_fd;

        pthread_t t;
        if (pthread_create(&t, NULL, connection_thread, pfd) == 0) {
            pthread_detach(t);
        } else {
            free(pfd);
            close(client_fd);
        }
    }

    close(listen_fd);
    curl_global_cleanup();
    return 0;
}
