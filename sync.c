#include <stdio.h>

#include <stdlib.h>

#include <string.h>

#include <stdint.h>

#include <stdbool.h>

#include <math.h>

#include <time.h>

#include <unistd.h>

#include <pthread.h>

#include <signal.h>

#include <errno.h>

#include <sys/socket.h>

#include <netinet/in.h>

#include <arpa/inet.h>

#include <alsa/asoundlib.h>
#include <termios.h>
#include <fcntl.h>

/* ─────────────────────────────────────────────
 * Live Keyboard Input (Non-blocking via /dev/tty)
 * ───────────────────────────────────────────── */


static struct termios orig_termios;
static int tty_fd = -1;

static void disable_raw_mode() {
    if (tty_fd != -1) {
        tcsetattr(tty_fd, TCSANOW, &orig_termios);
        close(tty_fd);
    }
}

static void enable_raw_mode() {
    /* Open the terminal explicitly, ignoring piped stdin */
    tty_fd = open("/dev/tty", O_RDWR);
    if (tty_fd == -1) return; /* Fail silently if no terminal attached */

    tcgetattr(tty_fd, &orig_termios);
    atexit(disable_raw_mode);
    struct termios raw = orig_termios;
    /* Disable echo and canonical mode */
    raw.c_lflag &= ~(ECHO | ICANON);
    tcsetattr(tty_fd, TCSANOW, &raw);

    /* Set tty to non-blocking */
    int flags = fcntl(tty_fd, F_GETFL, 0);
    fcntl(tty_fd, F_SETFL, flags | O_NONBLOCK);
}

/* ─────────────────────────────────────────────
 * Config
 * ───────────────────────────────────────────── */

#define RATE              48000
#define CHANNELS          2
#define FORMAT            SND_PCM_FORMAT_S16_LE
#define BYTES_PER_FRAME   (CHANNELS * 2)      
#define PERIOD_FRAMES     1024                /* Increased to ~21.3ms for BT stability */
#define PERIOD_BYTES      (PERIOD_FRAMES * BYTES_PER_FRAME)
#define BUFFER_PERIODS    8                  /* Increased software buffer depth */

/* Ring buffer: holds 2 seconds of audio */
#define RING_FRAMES       (RATE * 2)
#define RING_BYTES        (RING_FRAMES * BYTES_PER_FRAME)

#define MAX_SPEAKERS      8
#define CAL_PERIODS       80
#define CONVERGE_FRAMES   48              
#define WINDUP_FRAMES     4800            
#define STEP_CLAMP_FRAMES 96              
#define DEFAULT_POLL_MS   20
#define DEFAULT_HR_MS     10
#define DEFAULT_TEL_PORT  9876

/* ANSI */
#define R    "\033[0m"
#define BOLD "\033[1m"
#define GR   "\033[32m"
#define YL   "\033[33m"
#define RD   "\033[31m"
#define CY   "\033[36m"
#define DIM  "\033[2m"
#define MG   "\033[35m"


/* ANSI */

#define R "\033[0m"

#define BOLD "\033[1m"

#define GR "\033[32m"

#define YL "\033[33m"

#define RD "\033[31m"

#define CY "\033[36m"

#define DIM "\033[2m"

#define MG "\033[35m"

/* ─────────────────────────────────────────────

* Ring buffer (single producer, N consumers)

* ───────────────────────────────────────────── */



typedef struct {

uint8_t data[RING_BYTES];

volatile size_t write_pos; /* frames written by producer */

volatile bool eof;

} RingBuf;



static RingBuf RB;



/* Write frames into ring (producer) */

static void ring_write(const void *buf, size_t frames) {

size_t pos = RB.write_pos % RING_FRAMES;

size_t avail = RING_FRAMES - pos;

size_t first = (frames < avail) ? frames : avail;

memcpy(RB.data + pos * BYTES_PER_FRAME, buf, first * BYTES_PER_FRAME);

if (frames > first)

memcpy(RB.data, (uint8_t*)buf + first * BYTES_PER_FRAME,

(frames - first) * BYTES_PER_FRAME);

__sync_fetch_and_add(&RB.write_pos, frames);

}



/* Read frames from ring (consumer) — blocks until data available */

static bool ring_read(size_t *read_pos, void *buf, size_t frames) {

while (true) {

size_t avail = RB.write_pos - *read_pos;

if (avail >= frames) break;

if (RB.eof) return false;

usleep(500);

}

size_t pos = *read_pos % RING_FRAMES;

size_t space = RING_FRAMES - pos;

size_t first = (frames < space) ? frames : space;

memcpy(buf, RB.data + pos * BYTES_PER_FRAME, first * BYTES_PER_FRAME);

if (frames > first)

memcpy((uint8_t*)buf + first * BYTES_PER_FRAME,

RB.data, (frames - first) * BYTES_PER_FRAME);

*read_pos += frames;

return true;

}



/* ─────────────────────────────────────────────

* PID

* ───────────────────────────────────────────── */



typedef struct {

double target;

double Kp, Ki, Kd;

double integral;

double prev_error;

struct timespec last_t;

bool ready;

} PID;

/* ─────────────────────────────────────────────
 * Speaker
 * ───────────────────────────────────────────── */

typedef struct {
    char      addr[18];
    char      name[32];
    char      dev[72];
    snd_pcm_t *pcm;
    float     gain;           
    
    double    hw_offset_ms;   
    size_t    delay_line_frames;
    uint8_t   *delay_line;
    size_t    delay_pos;

    pthread_mutex_t   lock;
    snd_pcm_sframes_t delay_frames;
    bool              timing_valid;
    int               xruns;
    size_t            ring_read_pos;  

    PID    pid;
    double floor_frames;
    double rewind_accum;
    double correction;
    double error_frames;
    bool   converged;
    int    samples;

    volatile bool active; /* <--- NEW: Tracks connection state */
    pthread_t write_thread;
} Speaker;

/* ─────────────────────────────────────────────

* Daemon globals

* ───────────────────────────────────────────── */



static struct {

Speaker spk[MAX_SPEAKERS];

int n;

double target_frames;

double headroom_frames;

int poll_ms;

bool dry_run;

double Kp, Ki, Kd;

char src_dev[64];

snd_pcm_t *src_pcm;

volatile bool running;

pthread_t pid_thread;

pthread_t reader_thread;

int tel_port;

int udp_fd;

} D;



/* ─────────────────────────────────────────────

* ALSA helpers

* ───────────────────────────────────────────── */



static int open_playback(snd_pcm_t **pcm, const char *dev) {

int err = snd_pcm_open(pcm, dev, SND_PCM_STREAM_PLAYBACK, 0);

if (err < 0) {

fprintf(stderr, "[ERROR] open(%s): %s\n", dev, snd_strerror(err));

return err;

}



snd_pcm_hw_params_t *hw; snd_pcm_hw_params_alloca(&hw);

snd_pcm_hw_params_any(*pcm, hw);

snd_pcm_hw_params_set_access(*pcm, hw, SND_PCM_ACCESS_RW_INTERLEAVED);

snd_pcm_hw_params_set_format(*pcm, hw, FORMAT);

snd_pcm_hw_params_set_channels(*pcm, hw, CHANNELS);

unsigned int rate = RATE;

snd_pcm_hw_params_set_rate_near(*pcm, hw, &rate, 0);

snd_pcm_uframes_t period = PERIOD_FRAMES;

snd_pcm_hw_params_set_period_size_near(*pcm, hw, &period, 0);

snd_pcm_uframes_t buf = PERIOD_FRAMES * BUFFER_PERIODS;

snd_pcm_hw_params_set_buffer_size_near(*pcm, hw, &buf);

err = snd_pcm_hw_params(*pcm, hw);

if (err < 0) {

fprintf(stderr, "[ERROR] hw_params(%s): %s\n", dev, snd_strerror(err));

return err;

}



snd_pcm_sw_params_t *sw; snd_pcm_sw_params_alloca(&sw);

snd_pcm_sw_params_current(*pcm, sw);

snd_pcm_sw_params_set_start_threshold(*pcm, sw, PERIOD_FRAMES * 2);

snd_pcm_sw_params_set_avail_min(*pcm, sw, PERIOD_FRAMES);

snd_pcm_sw_params(*pcm, sw);

return 0;

}



/* ─────────────────────────────────────────────

* Reader thread — fills ring buffer from source

* ───────────────────────────────────────────── */



static uint8_t read_tmp[PERIOD_BYTES];


/* ─────────────────────────────────────────────
 * Reader thread (Robust Pipe Handling)
 * ───────────────────────────────────────────── */

static uint8_t read_tmp[PERIOD_BYTES];

static void *reader_thread_fn(void *arg) {
    (void)arg;

    while (D.running) {
        snd_pcm_sframes_t n;
        if (D.src_pcm) {
            n = snd_pcm_readi(D.src_pcm, read_tmp, PERIOD_FRAMES);
            if (n == -EPIPE) { snd_pcm_recover(D.src_pcm, n, 1); continue; }
            if (n <= 0) { usleep(1000); continue; }
            ring_write(read_tmp, n);
        } else {
            /* Robust Pipe Read: Accumulate data until we have a full period */
            size_t total_bytes = 0;
            uint8_t *ptr = read_tmp;
            
            while (total_bytes < PERIOD_BYTES && D.running) {
                ssize_t got = read(STDIN_FILENO, ptr, PERIOD_BYTES - total_bytes);
                if (got <= 0) {
                    if (got < 0 && errno == EINTR) continue; 
                    goto end_read; 
                }
                ptr += got;
                total_bytes += got;
            }
            n = total_bytes / BYTES_PER_FRAME;
            ring_write(read_tmp, n);
        }
    }

end_read:
    RB.eof = true;
    return NULL;
}

/* ─────────────────────────────────────────────

* Per-speaker write thread

* ───────────────────────────────────────────── */



static uint8_t spk_buf[PERIOD_BYTES];

/* ─────────────────────────────────────────────
 * Per-speaker write thread
 * ───────────────────────────────────────────── */

/* ─────────────────────────────────────────────
 * Per-speaker write thread (Self-Cleaning on Disconnect)
 * ───────────────────────────────────────────── */

#define CROSSFADE_FRAMES 512

static void *speaker_write_fn(void *arg) {
    Speaker *s = (Speaker *)arg;
    
    if (RB.write_pos > PERIOD_FRAMES * 6) {
        s->ring_read_pos = RB.write_pos - (PERIOD_FRAMES * 6);
    } else {
        s->ring_read_pos = 0;
    }
    
    uint8_t local_buf[PERIOD_BYTES]; 
    int16_t crossfade_buffer[CROSSFADE_FRAMES * CHANNELS]; 

    while (D.running && s->active) {
        bool jumped = false;
        long applied_jump = 0;

        pthread_mutex_lock(&s->lock);
        long rw = (long)s->rewind_accum;
        s->rewind_accum = 0; 
        pthread_mutex_unlock(&s->lock);

        if (rw != 0) {
            long max_step = PERIOD_FRAMES / 8;
            if (rw > max_step) rw = max_step;
            if (rw < -max_step) rw = -max_step;

            if (rw > 0) { 
                s->ring_read_pos -= rw;
                applied_jump = -rw;
                jumped = true;
            } else {      
                long skip = -rw;
                size_t current_avail = RB.write_pos - s->ring_read_pos;
                size_t hard_limit = PERIOD_FRAMES * 4;
                if (current_avail > (size_t)skip + hard_limit) {
                    s->ring_read_pos += skip;
                    applied_jump = skip;
                    jumped = true;
                }
            }
        }

        if (jumped) {
             size_t pre_jump_pos = s->ring_read_pos - applied_jump;
             ring_read(&pre_jump_pos, crossfade_buffer, CROSSFADE_FRAMES);
        }

        if (!ring_read(&s->ring_read_pos, local_buf, PERIOD_FRAMES)) break;

        if (jumped) {
            int16_t *current_samples = (int16_t *)local_buf;
            for (int i = 0; i < CROSSFADE_FRAMES; i++) {
                float fade_in = (float)i / (float)CROSSFADE_FRAMES;
                float fade_out = 1.0f - fade_in;
                for (int ch = 0; ch < CHANNELS; ch++) {
                    int idx = (i * CHANNELS) + ch;
                    float old_val = crossfade_buffer[idx] * fade_out;
                    float new_val = current_samples[idx] * fade_in;
                    current_samples[idx] = (int16_t)(old_val + new_val);
                }
            }
        }

        if (s->delay_line != NULL && s->delay_line_frames > 0) {
            uint32_t *local_frames = (uint32_t *)local_buf;
            uint32_t *delay_frames = (uint32_t *)s->delay_line;
            for (int i = 0; i < PERIOD_FRAMES; i++) {
                uint32_t old_frame = delay_frames[s->delay_pos];
                delay_frames[s->delay_pos] = local_frames[i];
                local_frames[i] = old_frame;
                if (++s->delay_pos >= s->delay_line_frames) s->delay_pos = 0;
            }
        }

        if (s->gain != 1.0f) {
            int16_t *samples = (int16_t *)local_buf;
            int num_samples = PERIOD_FRAMES * CHANNELS;
            for (int i = 0; i < num_samples; i++) {
                float val = samples[i] * s->gain;
                samples[i] = val > 32767.0f ? 32767 : (val < -32768.0f ? -32768 : (int16_t)val);
            }
        }

        /* ALSA WRITE WITH DISCONNECT DETECTION */
        snd_pcm_sframes_t n = snd_pcm_writei(s->pcm, local_buf, PERIOD_FRAMES);
        if (n < 0) {
            int rec_err = snd_pcm_recover(s->pcm, n, 1);
            if (rec_err < 0 || n == -ENODEV) {
                /* FATAL ERROR: Speaker physically disconnected */
                pthread_mutex_lock(&s->lock);
                s->timing_valid = false;
                s->active = false; /* This signals the thread to exit */
                pthread_mutex_unlock(&s->lock);
                break; 
            }
            /* Normal xrun */
            pthread_mutex_lock(&s->lock);
            s->xruns++;
            s->ring_read_pos -= (PERIOD_FRAMES * 2); 
            pthread_mutex_unlock(&s->lock);
            continue; 
        }

        snd_pcm_sframes_t delay;
        if (snd_pcm_delay(s->pcm, &delay) == 0 && delay > 0) {
            pthread_mutex_lock(&s->lock);
            s->delay_frames = delay;
            s->timing_valid = true;
            s->samples++;
            pthread_mutex_unlock(&s->lock);
        }
    }

    /* ─── THREAD DEATH CLEANUP ─── */
    if (s->pcm) { snd_pcm_drop(s->pcm); snd_pcm_close(s->pcm); s->pcm = NULL; }
    if (s->delay_line) { free(s->delay_line); s->delay_line = NULL; }
    s->active = false;
    return NULL;
}

/* ─────────────────────────────────────────────

* PID thread

* ───────────────────────────────────────────── */

static void do_rewind(Speaker *s, double frames) {
    if (D.dry_run || frames == 0.0) return;
    
    /* We no longer call snd_pcm_rewind here. We just accumulate the 
     * correction. The speaker_write_fn will safely apply this to the 
     * user-space ring buffer read pointer. */
    pthread_mutex_lock(&s->lock);
    s->rewind_accum += frames;
    pthread_mutex_unlock(&s->lock);
}

/* ─────────────────────────────────────────────
 * PID
 * ───────────────────────────────────────────── */

static void pid_reset(PID *p) {
    p->integral = p->prev_error = 0.0;
    clock_gettime(CLOCK_MONOTONIC, &p->last_t);
    p->ready = false;
}

static double pid_step(PID *p, double measured) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    double dt = (now.tv_sec - p->last_t.tv_sec) +
                (now.tv_nsec - p->last_t.tv_nsec) * 1e-9;
    p->last_t = now;

    double error = p->target - measured;
    if (!p->ready || dt <= 0.0) {
        p->prev_error = error;
        p->ready = true;
        return 0.0;
    }

    p->integral += error * dt;
    if (p->integral > WINDUP_FRAMES) p->integral = WINDUP_FRAMES;
    if (p->integral < -WINDUP_FRAMES) p->integral = -WINDUP_FRAMES;

    double d = (error - p->prev_error) / dt;
    p->prev_error = error;

    double raw = p->Kp*error + p->Ki*p->integral + p->Kd*d;
    if (raw > STEP_CLAMP_FRAMES) raw = STEP_CLAMP_FRAMES;
    if (raw < -STEP_CLAMP_FRAMES) raw = -STEP_CLAMP_FRAMES;
    return raw;
}

/* ─────────────────────────────────────────────
 * PID thread
 * ───────────────────────────────────────────── */


/* ─────────────────────────────────────────────

* Calibration (speakers write independently)

* ───────────────────────────────────────────── */



static double calibrate_floor(Speaker *s) {

static uint8_t sil[PERIOD_BYTES];

double min_d = 1e9; int count = 0;

snd_pcm_prepare(s->pcm);

for (int i = 0; i < CAL_PERIODS; i++) {

snd_pcm_writei(s->pcm, sil, PERIOD_FRAMES);

snd_pcm_sframes_t d;

if (snd_pcm_delay(s->pcm, &d) == 0 && d > 0) {

if (d < min_d) min_d = d;

count++;

}

usleep(10000);

printf("."); fflush(stdout);

}

snd_pcm_drain(s->pcm);

snd_pcm_prepare(s->pcm);

return count > 0 ? min_d : RATE * 0.115;

}


/* ─────────────────────────────────────────────
 * Dynamic Discovery & Hot-Plugging Globals
 * ───────────────────────────────────────────── */

#define MAX_DISCOVERED 16

typedef struct {
    char mac[18];
    char name[64];
    bool is_connected; /* <--- NEW: Tracks OS connection state */
} DiscoveredDevice;

typedef struct {
    char mac[18];
    char name[64];
} HotplugRequest;

static DiscoveredDevice found_devs[MAX_DISCOVERED];
static int found_count = 0;
static int ui_state = 0; 

static pthread_mutex_t engine_lock = PTHREAD_MUTEX_INITIALIZER;

/* ─────────────────────────────────────────────
 * Scanner Engine (Two-Pass Active/Offline Discovery)
 * ───────────────────────────────────────────── */

static void scan_bluetooth_devices() {
    found_count = 0;
    
    /* PASS 1: Find devices currently connected to the OS */
    FILE *fp = popen("bluetoothctl devices Connected", "r");
    if (fp) {
        char line[256];
        while (fgets(line, sizeof(line), fp) && found_count < MAX_DISCOVERED) {
            if (strncmp(line, "Device ", 7) == 0) {
                char *mac = line + 7;
                char *name = strchr(mac, ' ');
                if (name) {
                    *name = '\0'; name++; name[strcspn(name, "\r\n")] = 0;
                    
                    bool already_active = false;
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        /* CRITICAL FIX: Only hide it if it is actively playing audio! */
                        if (strcmp(D.spk[i].addr, mac) == 0 && D.spk[i].active) {
                            already_active = true; break;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);

                    if (!already_active && strlen(name) > 0) {
                        strncpy(found_devs[found_count].mac, mac, 17);
                        found_devs[found_count].mac[17] = '\0';
                        strncpy(found_devs[found_count].name, name, 63);
                        found_devs[found_count].is_connected = true;
                        found_count++;
                    }
                }
            }
        }
        pclose(fp);
    }

    /* PASS 2: Find all other paired (but offline) devices */
    fp = popen("bluetoothctl devices", "r");
    if (fp) {
        char line[256];
        while (fgets(line, sizeof(line), fp) && found_count < MAX_DISCOVERED) {
            if (strncmp(line, "Device ", 7) == 0) {
                char *mac = line + 7;
                char *name = strchr(mac, ' ');
                if (name) {
                    *name = '\0'; name++; name[strcspn(name, "\r\n")] = 0;
                    
                    bool skip = false;
                    
                    /* Check if active in the engine */
                    pthread_mutex_lock(&engine_lock);
                    for (int i = 0; i < D.n; i++) {
                        if (strcmp(D.spk[i].addr, mac) == 0 && D.spk[i].active) {
                            skip = true; break;
                        }
                    }
                    pthread_mutex_unlock(&engine_lock);
                    
                    /* Check if we already found it in Pass 1 */
                    for (int i = 0; i < found_count; i++) {
                        if (strcmp(found_devs[i].mac, mac) == 0) {
                            skip = true; break;
                        }
                    }

                    if (!skip && strlen(name) > 0) {
                        strncpy(found_devs[found_count].mac, mac, 17);
                        found_devs[found_count].mac[17] = '\0';
                        strncpy(found_devs[found_count].name, name, 63);
                        found_devs[found_count].is_connected = false;
                        found_count++;
                    }
                }
            }
        }
        pclose(fp);
    }
}

/* ─────────────────────────────────────────────
 * Ghost Thread (Slot-Reusing Auto-Connect)
 * ───────────────────────────────────────────── */

static void *hotplug_thread_fn(void *arg) {
    HotplugRequest *req = (HotplugRequest *)arg;
    char cmd[256];
    
    snprintf(cmd, sizeof(cmd), "bluetoothctl pair %s > /dev/null 2>&1", req->mac);
    system(cmd);
    usleep(500000); 

    snprintf(cmd, sizeof(cmd), "bluetoothctl trust %s > /dev/null 2>&1", req->mac);
    system(cmd);
    usleep(500000);

    snprintf(cmd, sizeof(cmd), "bluetoothctl connect %s > /dev/null 2>&1", req->mac);
    system(cmd);
    sleep(2); 

    Speaker temp_s;
    memset(&temp_s, 0, sizeof(Speaker));
    strncpy(temp_s.addr, req->mac, 17);
    snprintf(temp_s.dev, 72, "bluealsa:DEV=%s,PROFILE=a2dp", temp_s.addr);
    strncpy(temp_s.name, req->name, 31);
    temp_s.gain = 1.0f;
    temp_s.hw_offset_ms = 0.0;
    
    size_t max_delay_frames = (size_t)(2.0 * RATE); 
    temp_s.delay_line = calloc(max_delay_frames, BYTES_PER_FRAME);
    temp_s.delay_line_frames = 0;
    temp_s.delay_pos = 0;
    pthread_mutex_init(&temp_s.lock, NULL);

    if (open_playback(&temp_s.pcm, temp_s.dev) < 0) {
        free(temp_s.delay_line);
        free(req);
        return NULL; 
    }

    temp_s.floor_frames = calibrate_floor(&temp_s);
    temp_s.pid.target = D.target_frames;
    temp_s.pid.Kp = D.Kp; temp_s.pid.Ki = D.Ki; temp_s.pid.Kd = D.Kd;
    pid_reset(&temp_s.pid);
    
    temp_s.active = true; /* Wake it up */

    /* INJECT INTO ENGINE & REUSE SLOTS IF DEAD */
    pthread_mutex_lock(&engine_lock); 
    
    int slot = -1;
    for (int i = 0; i < D.n; i++) {
        if (strcmp(D.spk[i].addr, temp_s.addr) == 0) {
            slot = i; 
            break; /* Re-using an existing slot! */
        }
    }
    if (slot == -1 && D.n < MAX_SPEAKERS) {
        slot = D.n;
        D.n++; /* Brand new speaker slot */
    }

    if (slot != -1) {
        /* Preserve tuning offset from before it disconnected */
        temp_s.hw_offset_ms = D.spk[slot].hw_offset_ms; 
        
        D.spk[slot] = temp_s; 
        
        /* Spin up thread in detached state so it doesn't leak memory on death */
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        pthread_create(&D.spk[slot].write_thread, &attr, speaker_write_fn, &D.spk[slot]);
        pthread_attr_destroy(&attr);
    } else {
        snd_pcm_close(temp_s.pcm);
        free(temp_s.delay_line);
    }
    pthread_mutex_unlock(&engine_lock);
    
    free(req);
    return NULL;
}

/* ─────────────────────────────────────────────
 * PID & UI Thread
 * ───────────────────────────────────────────── */
static void *pid_thread_fn(void *arg) {
    (void)arg;
    int iter = 0;
    char c;
    int step_ms = 1; 
    int selected_spk = 0; 

    size_t target_dist = PERIOD_FRAMES * 4;
    const double DEADBAND_FRAMES = 960.0; 
    double smoothed_dist[MAX_SPEAKERS] = {0};

    while (D.running) {
        iter++;

        /* --- KEYBOARD LOGIC (Unchanged from before) --- */
        if (tty_fd != -1) {
            while (read(tty_fd, &c, 1) == 1) {
                if (c == 'q' || c == 'Q') { 
                    if (ui_state == 1) { ui_state = 0; system("bluetoothctl scan off > /dev/null 2>&1 &"); continue; } 
                    else { D.running = false; break; }
                }
                
                if (ui_state == 0) {
                    if (c == 's' || c == 'S') { 
                        ui_state = 1; 
                        system("bluetoothctl --timeout 20 scan on > /dev/null 2>&1 &");
                        scan_bluetooth_devices(); 
                        continue; 
                    }
                    if (c >= '1' && c <= '8') {
                        int idx = c - '1';
                        if (idx < D.n) selected_spk = idx;
                    }
                    if (c == '\033') { 
                        char seq[2];
                        if (read(tty_fd, &seq[0], 1) == 0) continue;
                        if (read(tty_fd, &seq[1], 1) == 0) continue;

                        if (seq[0] == '[') {
                            pthread_mutex_lock(&engine_lock);
                            if (selected_spk < D.n && D.spk[selected_spk].active) {
                                pthread_mutex_lock(&D.spk[selected_spk].lock);
                                if (seq[1] == 'A') D.spk[selected_spk].hw_offset_ms += step_ms; 
                                if (seq[1] == 'B') D.spk[selected_spk].hw_offset_ms -= step_ms; 
                                double off = D.spk[selected_spk].hw_offset_ms;
                                D.spk[selected_spk].delay_line_frames = (size_t)((off > 0 ? off : 0) / 1000.0 * RATE);
                                pthread_mutex_unlock(&D.spk[selected_spk].lock);
                            }
                            pthread_mutex_unlock(&engine_lock);
                        }
                    }
                }
                else if (ui_state == 1) {
                    if (c == '\033') { ui_state = 0; system("bluetoothctl scan off > /dev/null 2>&1 &"); continue; } 
                    if (c == 'r' || c == 'R') { scan_bluetooth_devices(); continue; }
                    
                    if (c >= '1' && c <= '9') {
                        int idx = c - '1';
                        if (idx < found_count && D.n < MAX_SPEAKERS) {
                            HotplugRequest *req = malloc(sizeof(HotplugRequest));
                            strcpy(req->mac, found_devs[idx].mac);
                            strcpy(req->name, found_devs[idx].name);
                            
                            pthread_t hp_thread;
                            pthread_create(&hp_thread, NULL, hotplug_thread_fn, req);
                            pthread_detach(hp_thread); 
                            
                            ui_state = 0; 
                            system("bluetoothctl scan off > /dev/null 2>&1 &");
                        }
                    }
                }
            }
        }

        /* --- 2. PID MATH --- */
        pthread_mutex_lock(&engine_lock); 
        for (int i = 0; i < D.n; i++) {
            Speaker *s = &D.spk[i];
            
            /* SKIP PID IF DEAD */
            if (!s->active) continue; 

            pthread_mutex_lock(&s->lock);
            if (!s->timing_valid) { 
                pthread_mutex_unlock(&s->lock); 
                continue; 
            }

            size_t actual_dist = RB.write_pos - s->ring_read_pos;
            if (smoothed_dist[i] == 0) smoothed_dist[i] = (double)actual_dist;
            
            smoothed_dist[i] = (0.05 * (double)actual_dist) + (0.95 * smoothed_dist[i]);
            
            s->error_frames = smoothed_dist[i] - (double)target_dist;
            s->converged = fabs(s->error_frames) < DEADBAND_FRAMES;

            s->pid.target = (double)target_dist;
            double corr = pid_step(&s->pid, smoothed_dist[i]);
            
            if (fabs(s->error_frames) > DEADBAND_FRAMES) {
                if (fabs(s->error_frames) < DEADBAND_FRAMES * 2) { corr *= 0.25; }
                s->correction = corr;
                if (!D.dry_run) s->rewind_accum += corr;
            } else {
                s->correction = 0;
                pid_reset(&s->pid); 
            }
            pthread_mutex_unlock(&s->lock);
        }
        pthread_mutex_unlock(&engine_lock);

        /* --- 3. UI RENDERING --- */
        if (iter % 5 == 0) { 
            printf("\033[2J\033[H");
            
            if (ui_state == 1) {
                printf(BOLD
                    "╔══════════════════════════════════════════════════════════╗\n"
                    "║    Scan: Available Bluetooth Devices                     ║\n"
                    "╚══════════════════════════════════════════════════════════╝\n\n" R);
                
                if (found_count == 0) {
                    printf("  " YL "Scanning the airwaves... Press [R] to refresh." R "\n\n");
                } else {
                    printf("  Found %d devices ready to add:\n\n", found_count);
                    for (int i = 0; i < found_count; i++) {
                        /* Color code the connection status */
                        const char *status = found_devs[i].is_connected ? GR "[ONLINE] " R : DIM "[OFFLINE]" R;
                        
                        printf("  " CY "[%d]" R "  %s  " BOLD "%-20s" R "  " DIM "(%s)" R "\n", 
                               i + 1, status, found_devs[i].name, found_devs[i].mac);
                    }
                    printf("\n");
                }
                
                printf(BOLD "  --- SCANNER CONTROLS ---" R "\n");
                printf("  [1-9]       Connect & Add Device\n");
                printf("  [R]         Refresh List\n");
                printf("  [Q / ESC]   Return to Dashboard\n");
                fflush(stdout);
            } 
            else {
                printf(BOLD "╔══════════════════════════════════════════════════════════╗\n"
                            "║    BlueALSA Multi-Speaker Live Sync · bluealsa_sync      ║\n"
                            "╚══════════════════════════════════════════════════════════╝\n" R);

                time_t now = time(NULL); struct tm *t = localtime(&now);
                printf("  Ring Buffer Target Depth: " CY "%.0f fr (%.1f ms)" R
                       "   Iter %d   %02d:%02d:%02d\n\n",
                       (double)target_dist, (double)target_dist*1000.0/RATE,
                       iter, t->tm_hour, t->tm_min, t->tm_sec);

                pthread_mutex_lock(&engine_lock);
                for (int i = 0; i < D.n; i++) {
                    Speaker *s = &D.spk[i];
                    pthread_mutex_lock(&s->lock);
                    bool valid    = s->timing_valid;
                    double meas   = valid ? (double)s->delay_frames : 0;
                    int xruns     = s->xruns;
                    pthread_mutex_unlock(&s->lock);

                    const char *selector = (i == selected_spk) ? CY "▶ " R : "  ";
                    printf("%s" BOLD "%s" R "  " DIM "%s" R "\n", selector, s->name, s->addr);

                    if (!s->active) {
                        printf("    " RD "DISCONNECTED" R "\n\n");
                        continue;
                    }

                    if (!valid) { printf("    " YL "BUFFERING..." R "\n\n"); continue; }

                    double ratio = smoothed_dist[i] / ((double)target_dist * 1.5);
                    if (ratio > 1.0) ratio = 1.0;
                    if (ratio < 0.0) ratio = 0.0;
                    int filled = (int)(ratio * 26);
                    double ea   = fabs(s->error_frames);
                    const char *col = ea < DEADBAND_FRAMES ? GR : ea < 1000 ? YL : RD;

                    printf("    %s", col);
                    for (int b = 0; b < 26; b++)
                        printf("%s", b < filled ? "█" : DIM "░" R);
                    
                    printf(R "  ALSA Delay: %.0f fr\n", meas);

                    printf("    error %+6.0f fr (%+.1f ms)  corr %+.0f fr  "
                           "xruns %d  %s\n",
                           s->error_frames, s->error_frames*1000.0/RATE,
                           s->correction, xruns,
                           s->converged ? GR "✓ locked" R : YL "syncing" R);
                    
                    printf("    floor %.0f fr (%.1f ms)  " CY "[LIVE Offset: %+.1f ms]" R "  samples %d\n\n",
                       s->floor_frames, s->floor_frames*1000.0/RATE, s->hw_offset_ms, s->samples);
                }

                if (D.n >= 2) {
                    double max_val = -1e9, min_val = 1e9;
                    int valid_count = 0;
                    for (int i = 0; i < D.n; i++) {
                        if (D.spk[i].timing_valid && D.spk[i].active && smoothed_dist[i] > 0) {
                            if (smoothed_dist[i] > max_val) max_val = smoothed_dist[i];
                            if (smoothed_dist[i] < min_val) min_val = smoothed_dist[i];
                            valid_count++;
                        }
                    }
                    if (valid_count >= 2) {
                        double drift_spread = max_val - min_val;
                        const char *dc = drift_spread < 96 ? GR : drift_spread < 300 ? YL : RD;
                        printf("  Total System Spread (Max-Min): %s%.0f fr (%.2f ms)" R "\n", 
                                dc, drift_spread, drift_spread*1000.0/RATE);
                    }
                }
                pthread_mutex_unlock(&engine_lock);
                
                printf("\n" BOLD "  --- LIVE TUNING CONTROLS ---" R "\n");
                if (D.n > 0) {
                    printf("  [1-%d]       Select Speaker to tune (Currently: %s)\n", D.n, D.spk[selected_spk].name);
                }
                printf("  [Up/Down]   Adjust Offset for selected speaker\n");
                printf("  [S]         Scan & Add Bluetooth Device\n");
                printf("  [Q]         Quit\n");
                
                fflush(stdout);
            }
        }
        usleep(D.poll_ms * 1000);
    }
    return NULL;
}

/* ─────────────────────────────────────────────
 * Signal + args + main
 * ───────────────────────────────────────────── */

static void on_signal(int s) { (void)s; D.running = false; }

static void usage(const char *p) {
    fprintf(stderr,
        "Usage: %s [options]\n"
        "  --dev1 to --dev8 MAC      BT speaker MAC addresses\n"
        "  --source DEV              ALSA capture device (default: stdin)\n"
        "  --headroom-ms N           Extra headroom ms (default: 10)\n"
        "  --poll-ms N               PID poll interval ms (default: 20)\n"
        "  --dry-run                 No corrections\n"
        "  --gain1 to --gain8 F      Digital volume multiplier (default 1.0)\n"
        "  --offset1 to --offset8 ms Hardware latency compensation in ms\n"
        "  --Kp/Ki/Kd F              PID gains\n\n"
        "Example:\n"
        "  parec ... | sudo chrt -f 99 %s --dev1 B0:F1... --dev2 4F:68...\n",
        p, p);
    exit(1);
}

int main(int argc, char *argv[]) {
    D.headroom_frames = DEFAULT_HR_MS / 1000.0 * RATE;
    D.poll_ms  = DEFAULT_POLL_MS;
    D.tel_port = DEFAULT_TEL_PORT;
    D.Kp = 0.6; D.Ki = 0.01; D.Kd = 0.05;
    D.n = 0;
    strcpy(D.src_dev, "");

    for (int i = 0; i < MAX_SPEAKERS; i++) {
        D.spk[i].gain = 1.0f;
        D.spk[i].hw_offset_ms = 0.0;
        D.spk[i].delay_line = NULL;
        D.spk[i].active = false;
        pthread_mutex_init(&D.spk[i].lock, NULL);
    }

    for (int i = 1; i < argc; i++) {
        int idx;
        if (sscanf(argv[i], "--dev%d", &idx) == 1 && i + 1 < argc) {
            idx--; 
            if (idx >= 0 && idx < MAX_SPEAKERS) {
                Speaker *s = &D.spk[idx];
                strncpy(s->addr, argv[++i], 17);
                snprintf(s->dev, 72, "bluealsa:DEV=%s,PROFILE=a2dp", s->addr);
                snprintf(s->name, 32, "Speaker-%d", idx + 1);
                s->active = true;
                if (idx + 1 > D.n) D.n = idx + 1; 
            }
        }
        else if (sscanf(argv[i], "--offset%d", &idx) == 1 && i + 1 < argc) {
            idx--; if (idx >= 0 && idx < MAX_SPEAKERS) D.spk[idx].hw_offset_ms = atof(argv[++i]);
        }
        else if (sscanf(argv[i], "--gain%d", &idx) == 1 && i + 1 < argc) {
            idx--; if (idx >= 0 && idx < MAX_SPEAKERS) D.spk[idx].gain = atof(argv[++i]);
        }
        else if (!strcmp(argv[i],"--source")      && i+1<argc) strncpy(D.src_dev, argv[++i], 63);
        else if (!strcmp(argv[i],"--headroom-ms") && i+1<argc) D.headroom_frames = atof(argv[++i])/1000.0*RATE;
        else if (!strcmp(argv[i],"--poll-ms")     && i+1<argc) D.poll_ms = atoi(argv[++i]);
        else if (!strcmp(argv[i],"--tel-port")    && i+1<argc) D.tel_port = atoi(argv[++i]);
        else if (!strcmp(argv[i],"--dry-run"))    D.dry_run = true;
        else if (!strcmp(argv[i],"--Kp") && i+1<argc) D.Kp = atof(argv[++i]);
        else if (!strcmp(argv[i],"--Ki") && i+1<argc) D.Ki = atof(argv[++i]);
        else if (!strcmp(argv[i],"--Kd") && i+1<argc) D.Kd = atof(argv[++i]);
        else { fprintf(stderr,"Unknown arg: %s\n",argv[i]); usage(argv[0]); }
    }

    /* REMOVED D.n < 2 CHECK. Engine can start totally empty now! */

    double min_offset = 0.0;
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].active && D.spk[i].hw_offset_ms < min_offset) 
            min_offset = D.spk[i].hw_offset_ms;
    }

    printf("\n[INIT] Normalizing HW Offsets (Base shift: %+.1f ms)...\n", min_offset);
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        D.spk[i].hw_offset_ms -= min_offset; 
        
        size_t max_delay_frames = (size_t)(2.0 * RATE); 
        D.spk[i].delay_line = calloc(max_delay_frames, BYTES_PER_FRAME);
        D.spk[i].delay_pos = 0;
        
        if (D.spk[i].hw_offset_ms > 0) {
            D.spk[i].delay_line_frames = (size_t)((D.spk[i].hw_offset_ms / 1000.0) * RATE);
            printf("       %s : starting with %.1f ms delay\n", D.spk[i].name, D.spk[i].hw_offset_ms);
        } else {
            D.spk[i].delay_line_frames = 0;
            printf("       %s : starting at zero delay baseline\n", D.spk[i].name);
        }
    }

    printf("\n[INIT] Opening PCM handles...\n");
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        printf("       [%s] ... ", D.spk[i].addr); fflush(stdout);
        if (open_playback(&D.spk[i].pcm, D.spk[i].dev) < 0) {
            printf(RD "FAIL" R "\n");
            D.spk[i].active = false; /* Mark as dead if it fails to open at boot */
            continue;
        }
        printf(GR "OK" R "\n");
    }

    if (strlen(D.src_dev)) {
        printf("[INIT] Source: %s ... ", D.src_dev); fflush(stdout);
        snd_pcm_open(&D.src_pcm, D.src_dev, SND_PCM_STREAM_CAPTURE, 0);
        snd_pcm_hw_params_t *hw; snd_pcm_hw_params_alloca(&hw);
        snd_pcm_hw_params_any(D.src_pcm, hw);
        snd_pcm_hw_params_set_access(D.src_pcm, hw, SND_PCM_ACCESS_RW_INTERLEAVED);
        snd_pcm_hw_params_set_format(D.src_pcm, hw, FORMAT);
        snd_pcm_hw_params_set_channels(D.src_pcm, hw, CHANNELS);
        unsigned int rate = RATE;
        snd_pcm_hw_params_set_rate_near(D.src_pcm, hw, &rate, 0);
        snd_pcm_hw_params(D.src_pcm, hw);
        printf(GR "OK" R "\n");
    } else {
        D.src_pcm = NULL;
        printf("[INIT] Source: stdin (S16LE 48kHz stereo)\n");
    }

    printf("[CAL]  Floor latency per speaker...\n");
    for (int i = 0; i < D.n; i++) {
        if (!D.spk[i].active) continue;
        printf("       %s [%s] ", D.spk[i].name, D.spk[i].addr);
        fflush(stdout);
        D.spk[i].floor_frames = calibrate_floor(&D.spk[i]);
        printf(" " GR "%.0f fr (%.1f ms)" R "\n", D.spk[i].floor_frames, D.spk[i].floor_frames * 1000.0 / RATE);
    }

    for (int i = 0; i < D.n; i++) {
        D.spk[i].pid.Kp = D.Kp;
        D.spk[i].pid.Ki = D.Ki;
        D.spk[i].pid.Kd = D.Kd;
        pid_reset(&D.spk[i].pid);
    }

    signal(SIGINT, on_signal); signal(SIGTERM, on_signal);

    enable_raw_mode();

    D.running = true;
    pthread_create(&D.reader_thread, NULL, reader_thread_fn, NULL);

    usleep(200000);

    /* Start write threads as DETACHED so they can die gracefully without memory leaks */
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    for (int i = 0; i < D.n; i++) {
        if (D.spk[i].active) {
            pthread_create(&D.spk[i].write_thread, &attr, speaker_write_fn, &D.spk[i]);
        }
    }
    pthread_attr_destroy(&attr);

    pthread_create(&D.pid_thread, NULL, pid_thread_fn, NULL);

    /* Block until exit */
    pthread_join(D.reader_thread, NULL);
    D.running = false;
    pthread_join(D.pid_thread, NULL);
    
    usleep(500000); /* Give detached write threads half a second to self-destruct */

    printf("\n[STOP] Closing...\n");
    for (int i = 0; i < D.n; i++) {
        /* Only clean up things that haven't already cleaned themselves up */
        if (D.spk[i].pcm) {
            snd_pcm_drop(D.spk[i].pcm); 
            snd_pcm_close(D.spk[i].pcm);
        }
        if (D.spk[i].delay_line) free(D.spk[i].delay_line);
    }
    if (D.src_pcm) snd_pcm_close(D.src_pcm);
    printf("[STOP] Done.\n");
    return 0;
}