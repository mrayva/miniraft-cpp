// LD_PRELOAD shim that makes storage calls fail, for testing fail-stop on
// storage errors (tools/faults/kv_linearizability.py --storage-faults).
//
//   STORAGE_FAULT_ARM    path of a file; nothing fails until it exists
//   STORAGE_FAULT_OPS    comma-separated calls to fail: write, pwrite, fsync,
//                        fdatasync, rename, ftruncate (default: all of them)
//   STORAGE_FAULT_PATH   substring of the file's path (default ".durable.")
//   STORAGE_FAULT_SKIP   matching calls to let through after arming (default 0)
//   STORAGE_FAULT_ERRNO  EIO (default) or ENOSPC
//   STORAGE_FAULT_COUNT  calls to fail, then succeed again (default 1; 0 = all)
//
// The arm file may override any of these with KEY=VALUE lines (keys without
// the STORAGE_FAULT_ prefix: OPS=fsync, ERRNO=ENOSPC, ...), so a harness can
// choose each fault when it arms it. Each new arm file (another inode or
// modification time, as an atomic replace gives) is a new fault: its settings
// replace the previous arm's, and its skip and count start over, so one
// process can be armed again after a fault it survived or that never fired.
//
// A failed call returns -1 with errno set and does nothing, as a disk that
// rejected the request; it is reported on stderr as "storage fault: ...".
// Calls go through to libc until the fault is armed, so the shim costs one
// stat() per storage call before that.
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
#include <sys/types.h>
#include <unistd.h>

static const char* Arm;
static const char* Ops;
static const char* PathPart;
static char ArmOps[256], ArmPath[PATH_MAX];
static atomic_int ArmLoaded;  // 0: not yet, 1: loading, 2: loaded.
static dev_t ArmDev;          // The loaded arm file's identity.
static ino_t ArmIno;
static struct timespec ArmMtime;
static long Skip;
static long Count = 1;
static int Errno = EIO;
// The environment's settings, which each arm file starts from.
static const char* EnvOps;
static const char* EnvPathPart;
static long EnvSkip, EnvCount = 1;
static int EnvErrno = EIO;
static atomic_long Matched;
static atomic_long Failed;
static atomic_int Disarmed;

__attribute__((constructor)) static void Init(void) {
    Arm = getenv("STORAGE_FAULT_ARM");
    Ops = getenv("STORAGE_FAULT_OPS");
    PathPart = getenv("STORAGE_FAULT_PATH");
    if (!PathPart || !*PathPart) PathPart = ".durable.";
    const char* value = getenv("STORAGE_FAULT_SKIP");
    if (value) Skip = atol(value);
    value = getenv("STORAGE_FAULT_COUNT");
    if (value) Count = atol(value);
    value = getenv("STORAGE_FAULT_ERRNO");
    if (value && strcmp(value, "ENOSPC") == 0) Errno = ENOSPC;
    EnvOps = Ops; EnvPathPart = PathPart; EnvSkip = Skip; EnvCount = Count; EnvErrno = Errno;
}

static int SameArm(const struct stat* st) {
    return st->st_dev == ArmDev && st->st_ino == ArmIno &&
        st->st_mtim.tv_sec == ArmMtime.tv_sec && st->st_mtim.tv_nsec == ArmMtime.tv_nsec;
}

// Read an arm file's overrides when it first appears, and start its fault
// afresh. Callers racing the load do not fail.
static int LoadArm(const struct stat* st) {
    int expected = atomic_load(&ArmLoaded);
    if (expected == 2 && SameArm(st)) return 1;
    if (expected == 1 || !atomic_compare_exchange_strong(&ArmLoaded, &expected, 1)) return 0;
    Ops = EnvOps; PathPart = EnvPathPart; Skip = EnvSkip; Count = EnvCount; Errno = EnvErrno;
    atomic_store(&Matched, 0);
    atomic_store(&Failed, 0);
    atomic_store(&Disarmed, 0);
    ArmDev = st->st_dev; ArmIno = st->st_ino; ArmMtime = st->st_mtim;
    FILE* file = fopen(Arm, "r");
    if (file) {
        char line[PATH_MAX + 32];
        while (fgets(line, sizeof line, file)) {
            line[strcspn(line, "\r\n")] = 0;
            char* value = strchr(line, '=');
            if (!value) continue;
            *value++ = 0;
            if (strcmp(line, "OPS") == 0) {
                snprintf(ArmOps, sizeof ArmOps, "%s", value);
                Ops = ArmOps;
            } else if (strcmp(line, "PATH") == 0 && *value) {
                snprintf(ArmPath, sizeof ArmPath, "%s", value);
                PathPart = ArmPath;
            } else if (strcmp(line, "SKIP") == 0) Skip = atol(value);
            else if (strcmp(line, "COUNT") == 0) Count = atol(value);
            else if (strcmp(line, "ERRNO") == 0) Errno = strcmp(value, "ENOSPC") == 0 ? ENOSPC : EIO;
        }
        fclose(file);
    }
    atomic_store(&ArmLoaded, 2);
    return 1;
}

static int WantsOp(const char* op) {
    if (!Ops || !*Ops) return 1;
    const size_t length = strlen(op);
    for (const char* p = Ops; (p = strstr(p, op)); p += length)
        if ((p == Ops || p[-1] == ',') && (p[length] == ',' || p[length] == 0)) return 1;
    return 0;
}

// Whether this call fails: armed, the operation and path match, past the
// skipped calls and within the failure count.
static int ShouldFail(const char* op, const char* path) {
    if (!Arm || !path) return 0;
    struct stat st;
    if (stat(Arm, &st) != 0 || !LoadArm(&st) || atomic_load(&Disarmed)) return 0;
    if (!WantsOp(op) || !strstr(path, PathPart)) return 0;
    if (atomic_fetch_add(&Matched, 1) < Skip) return 0;
    const long failed = atomic_fetch_add(&Failed, 1);
    if (Count > 0 && failed >= Count) {
        atomic_store(&Disarmed, 1);
        return 0;
    }
    char message[PATH_MAX + 64];
    const int n = snprintf(message, sizeof message, "storage fault: %s %s -> %s\n", op, path,
        Errno == ENOSPC ? "ENOSPC" : "EIO");
    if (n > 0) {
        static ssize_t (*real_write)(int, const void*, size_t);
        if (!real_write) real_write = dlsym(RTLD_NEXT, "write");
        (void)!real_write(2, message, (size_t)n < sizeof message ? (size_t)n : sizeof message - 1);
    }
    return 1;
}

static int FdFails(const char* op, int fd) {
    struct stat st;
    // No arm file, no fault: skip resolving the descriptor's path.
    if (!Arm || fd <= 2 || stat(Arm, &st) != 0) return 0;
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    const ssize_t n = readlink(link, path, sizeof path - 1);
    if (n <= 0) return 0;
    path[n] = 0;
    return ShouldFail(op, path);
}

#define REAL(name) static __typeof__(name)* real; if (!real) real = dlsym(RTLD_NEXT, #name)

ssize_t write(int fd, const void* buffer, size_t size) {
    REAL(write);
    if (FdFails("write", fd)) { errno = Errno; return -1; }
    return real(fd, buffer, size);
}

ssize_t pwrite(int fd, const void* buffer, size_t size, off_t offset) {
    REAL(pwrite);
    if (FdFails("pwrite", fd)) { errno = Errno; return -1; }
    return real(fd, buffer, size, offset);
}

ssize_t pwrite64(int fd, const void* buffer, size_t size, off_t offset) {
    REAL(pwrite64);
    if (FdFails("pwrite", fd)) { errno = Errno; return -1; }
    return real(fd, buffer, size, offset);
}

int fsync(int fd) {
    REAL(fsync);
    if (FdFails("fsync", fd)) { errno = Errno; return -1; }
    return real(fd);
}

int fdatasync(int fd) {
    REAL(fdatasync);
    if (FdFails("fdatasync", fd)) { errno = Errno; return -1; }
    return real(fd);
}

int ftruncate(int fd, off_t length) {
    REAL(ftruncate);
    if (FdFails("ftruncate", fd)) { errno = Errno; return -1; }
    return real(fd, length);
}

int ftruncate64(int fd, off_t length) {
    REAL(ftruncate64);
    if (FdFails("ftruncate", fd)) { errno = Errno; return -1; }
    return real(fd, length);
}

int rename(const char* from, const char* to) {
    REAL(rename);
    if (ShouldFail("rename", to)) { errno = Errno; return -1; }
    return real(from, to);
}

int renameat(int fromDir, const char* from, int toDir, const char* to) {
    REAL(renameat);
    if (ShouldFail("rename", to)) { errno = Errno; return -1; }
    return real(fromDir, from, toDir, to);
}
