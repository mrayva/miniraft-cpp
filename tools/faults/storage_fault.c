// LD_PRELOAD shim that makes storage calls fail or stall, for testing
// fail-stop on storage errors (tools/faults/kv_linearizability.py
// --storage-faults) and slow disks (--slow-disk).
//
// Failures:
//   STORAGE_FAULT_ARM    path of a file; nothing fails until it exists
//   STORAGE_FAULT_OPS    comma-separated calls to fail: write, pwrite, fsync,
//                        fdatasync, rename, ftruncate (default: all of them)
//   STORAGE_FAULT_PATH   substring of the file's path (default ".durable.")
//   STORAGE_FAULT_SKIP   matching calls to let through after arming (default 0)
//   STORAGE_FAULT_ERRNO  EIO (default), ENOSPC, or LIE: a matching fsync or
//                        fdatasync returns 0 without syncing, as a device
//                        that acknowledges flushes it never performs (other
//                        calls go through; --lying-fsync)
//   STORAGE_FAULT_COUNT  calls to fail, then succeed again (default 1; 0 = all)
//
// Delays, armed independently of failures:
//   STORAGE_DELAY_ARM    path of a file; nothing is delayed while it is absent
//   STORAGE_DELAY_OPS, STORAGE_DELAY_PATH, STORAGE_DELAY_SKIP: as above
//   STORAGE_DELAY_MS     how long each matching call stalls before it runs
//                        (default 100)
//   STORAGE_DELAY_COUNT  calls to delay (default 0 = every one while armed)
//
// An arm file may override its settings with KEY=VALUE lines (keys without
// the prefix: OPS=fsync, ERRNO=ENOSPC, MS=200, ...), so a harness can choose
// each fault when it arms it. Each new arm file (another inode or
// modification time, as an atomic replace gives) is a new fault: its settings
// replace the previous arm's, and its skip and count start over, so one
// process can be armed again after a fault it survived or that never fired.
//
// A failed call returns -1 with errno set and does nothing, as a disk that
// rejected the request; it is reported on stderr as "storage fault: ...". A
// delayed call sleeps in real time (not libfaketime's) and then runs; the
// first one of each arm is reported as "storage delay: ...". Calls go through
// to libc until an arm file exists, so before that the shim costs a stat()
// per arm per storage call.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

// Not an errno: matching syncs succeed without reaching the disk.
#define LIE (-1)

static int ParseErrno(const char* value) {
    if (value && strcmp(value, "ENOSPC") == 0) return ENOSPC;
    if (value && strcmp(value, "LIE") == 0) return LIE;
    return EIO;
}

struct TArm {
    const char* Prefix;  // Of its environment variables.
    const char* File;
    // The environment's settings, which each arm file starts from.
    const char* EnvOps;
    const char* EnvPathPart;
    long EnvSkip, EnvCount, EnvMs;
    int EnvErrno;
    // The loaded arm's settings.
    const char* Ops;
    const char* PathPart;
    long Skip, Count, Ms;
    int Errno;
    char OpsBuffer[256], PathBuffer[PATH_MAX];
    atomic_int Loaded;  // 0: not yet, 1: loading, 2: loaded.
    dev_t Dev;          // The loaded arm file's identity.
    ino_t Ino;
    struct timespec Mtime;
    atomic_long Matched;
    atomic_long Hit;
    atomic_int Disarmed;
};

static struct TArm Fault = {.Prefix = "STORAGE_FAULT_"};
static struct TArm Delay = {.Prefix = "STORAGE_DELAY_"};

static const char* Setting(const struct TArm* arm, const char* key) {
    char name[64];
    snprintf(name, sizeof name, "%s%s", arm->Prefix, key);
    return getenv(name);
}

static void InitArm(struct TArm* arm, long count) {
    arm->File = Setting(arm, "ARM");
    arm->EnvOps = Setting(arm, "OPS");
    arm->EnvPathPart = Setting(arm, "PATH");
    if (!arm->EnvPathPart || !*arm->EnvPathPart) arm->EnvPathPart = ".durable.";
    const char* value = Setting(arm, "SKIP");
    arm->EnvSkip = value ? atol(value) : 0;
    value = Setting(arm, "COUNT");
    arm->EnvCount = value ? atol(value) : count;
    value = Setting(arm, "ERRNO");
    arm->EnvErrno = ParseErrno(value);
    value = Setting(arm, "MS");
    arm->EnvMs = value ? atol(value) : 100;
    arm->Errno = arm->EnvErrno;
}

__attribute__((constructor)) static void Init(void) {
    InitArm(&Fault, 1);
    InitArm(&Delay, 0);
}

static int SameArm(const struct TArm* arm, const struct stat* st) {
    return st->st_dev == arm->Dev && st->st_ino == arm->Ino &&
        st->st_mtim.tv_sec == arm->Mtime.tv_sec && st->st_mtim.tv_nsec == arm->Mtime.tv_nsec;
}

// Read an arm file's overrides when it first appears, and start its fault
// afresh. Callers racing the load are let through.
static int LoadArm(struct TArm* arm, const struct stat* st) {
    int expected = atomic_load(&arm->Loaded);
    if (expected == 2 && SameArm(arm, st)) return 1;
    if (expected == 1 || !atomic_compare_exchange_strong(&arm->Loaded, &expected, 1)) return 0;
    arm->Ops = arm->EnvOps; arm->PathPart = arm->EnvPathPart; arm->Skip = arm->EnvSkip;
    arm->Count = arm->EnvCount; arm->Errno = arm->EnvErrno; arm->Ms = arm->EnvMs;
    atomic_store(&arm->Matched, 0);
    atomic_store(&arm->Hit, 0);
    atomic_store(&arm->Disarmed, 0);
    arm->Dev = st->st_dev; arm->Ino = st->st_ino; arm->Mtime = st->st_mtim;
    FILE* file = fopen(arm->File, "r");
    if (file) {
        char line[PATH_MAX + 32];
        while (fgets(line, sizeof line, file)) {
            line[strcspn(line, "\r\n")] = 0;
            char* value = strchr(line, '=');
            if (!value) continue;
            *value++ = 0;
            if (strcmp(line, "OPS") == 0) {
                snprintf(arm->OpsBuffer, sizeof arm->OpsBuffer, "%s", value);
                arm->Ops = arm->OpsBuffer;
            } else if (strcmp(line, "PATH") == 0 && *value) {
                snprintf(arm->PathBuffer, sizeof arm->PathBuffer, "%s", value);
                arm->PathPart = arm->PathBuffer;
            } else if (strcmp(line, "SKIP") == 0) arm->Skip = atol(value);
            else if (strcmp(line, "COUNT") == 0) arm->Count = atol(value);
            else if (strcmp(line, "ERRNO") == 0) arm->Errno = ParseErrno(value);
            else if (strcmp(line, "MS") == 0) arm->Ms = atol(value);
        }
        fclose(file);
    }
    atomic_store(&arm->Loaded, 2);
    return 1;
}

static int WantsOp(const struct TArm* arm, const char* op) {
    const char* ops = arm->Ops;
    if (!ops || !*ops) return 1;
    const size_t length = strlen(op);
    for (const char* p = ops; (p = strstr(p, op)); p += length)
        if ((p == ops || p[-1] == ',') && (p[length] == ',' || p[length] == 0)) return 1;
    return 0;
}

static int Exists(const struct TArm* arm) {
    struct stat st;
    return arm->File && stat(arm->File, &st) == 0;
}

static void Report(const char* message, int n) {
    if (n <= 0) return;
    static ssize_t (*real_write)(int, const void*, size_t);
    if (!real_write) real_write = dlsym(RTLD_NEXT, "write");
    const size_t limit = PATH_MAX + 63;
    (void)!real_write(2, message, (size_t)n < limit ? (size_t)n : limit);
}

// Whether this call is hit: armed, the operation and path match, past the
// skipped calls and within the count. An arm's first hit returns 2.
static int Hits(struct TArm* arm, const char* op, const char* path) {
    if (!arm->File || !path) return 0;
    struct stat st;
    if (stat(arm->File, &st) != 0 || !LoadArm(arm, &st) || atomic_load(&arm->Disarmed)) return 0;
    if (!WantsOp(arm, op) || !strstr(path, arm->PathPart)) return 0;
    if (atomic_fetch_add(&arm->Matched, 1) < arm->Skip) return 0;
    const long hit = atomic_fetch_add(&arm->Hit, 1);
    if (arm->Count > 0 && hit >= arm->Count) {
        atomic_store(&arm->Disarmed, 1);
        return 0;
    }
    return hit == 0 ? 2 : 1;
}

// Stall a matching call in real time: a raw clock_nanosleep, which
// libfaketime cannot scale.
static void Stall(const char* op, const char* path) {
    const int hit = Hits(&Delay, op, path);
    if (!hit) return;
    const long ms = Delay.Ms;
    if (hit == 2) {
        char message[PATH_MAX + 64];
        Report(message, snprintf(message, sizeof message, "storage delay: %s %s +%ld ms\n", op, path, ms));
    }
    struct timespec left = {ms / 1000, (ms % 1000) * 1000000L};
    while (syscall(SYS_clock_nanosleep, CLOCK_MONOTONIC, 0, &left, &left) != 0 && errno == EINTR) {}
}

// Whether this call fails, after any stall. A lying arm fails only syncs,
// which then report success, and reports its first lie only; its other
// matching calls go through (so give it OPS=fsync,fdatasync).
static int Check(const char* op, const char* path) {
    const int saved = errno;
    Stall(op, path);
    const int hit = Hits(&Fault, op, path);  // Loads a new arm's settings.
    errno = saved;
    if (!hit) return 0;
    const int lie = Fault.Errno == LIE;
    if (lie && strcmp(op, "fsync") != 0 && strcmp(op, "fdatasync") != 0) return 0;
    char message[PATH_MAX + 64];
    if (lie) {
        if (hit == 2) Report(message, snprintf(message, sizeof message, "storage lie: %s %s\n", op, path));
        return 1;
    }
    Report(message, snprintf(message, sizeof message, "storage fault: %s %s -> %s\n", op, path,
        Fault.Errno == ENOSPC ? "ENOSPC" : "EIO"));
    return 1;
}

static int FdCheck(const char* op, int fd) {
    // No arm file, no fault: skip resolving the descriptor's path.
    if (fd <= 2 || (!Exists(&Fault) && !Exists(&Delay))) return 0;
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    const ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return 0;
    path[n] = 0;
    return Check(op, path);
}

#define REAL(name) static __typeof__(name)* real; if (!real) real = dlsym(RTLD_NEXT, #name)

ssize_t write(int fd, const void* buffer, size_t size) {
    REAL(write);
    if (FdCheck("write", fd)) { errno = Fault.Errno; return -1; }
    return real(fd, buffer, size);
}

ssize_t pwrite(int fd, const void* buffer, size_t size, off_t offset) {
    REAL(pwrite);
    if (FdCheck("pwrite", fd)) { errno = Fault.Errno; return -1; }
    return real(fd, buffer, size, offset);
}

ssize_t pwrite64(int fd, const void* buffer, size_t size, off_t offset) {
    REAL(pwrite64);
    if (FdCheck("pwrite", fd)) { errno = Fault.Errno; return -1; }
    return real(fd, buffer, size, offset);
}

int fsync(int fd) {
    REAL(fsync);
    if (FdCheck("fsync", fd)) { if (Fault.Errno == LIE) return 0; errno = Fault.Errno; return -1; }
    return real(fd);
}

int fdatasync(int fd) {
    REAL(fdatasync);
    if (FdCheck("fdatasync", fd)) { if (Fault.Errno == LIE) return 0; errno = Fault.Errno; return -1; }
    return real(fd);
}

int ftruncate(int fd, off_t length) {
    REAL(ftruncate);
    if (FdCheck("ftruncate", fd)) { errno = Fault.Errno; return -1; }
    return real(fd, length);
}

int ftruncate64(int fd, off_t length) {
    REAL(ftruncate64);
    if (FdCheck("ftruncate", fd)) { errno = Fault.Errno; return -1; }
    return real(fd, length);
}

int rename(const char* from, const char* to) {
    REAL(rename);
    if (Check("rename", to)) { errno = Fault.Errno; return -1; }
    return real(from, to);
}

int renameat(int fromDir, const char* from, int toDir, const char* to) {
    REAL(renameat);
    if (Check("rename", to)) { errno = Fault.Errno; return -1; }
    return real(fromDir, from, toDir, to);
}
