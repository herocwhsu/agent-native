import os
import stat
import sys

MAX_FILE_BYTES = 64 * 1024 * 1024
CHUNK = 1024 * 1024
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def safe_parts(rel):
    parts = rel.split("/")
    if rel.startswith("/") or any(p in ("", ".", "..") for p in parts):
        return None
    return parts


def copy_stream(source, target, cap):
    total = 0
    while True:
        chunk = source.read(CHUNK)
        if not chunk:
            return True
        total += len(chunk)
        if total > cap:
            return False
        target.write(chunk)


def open_parent(root, parts):
    fd = os.open(root, DIR_FLAGS)
    try:
        for part in parts:
            nxt = os.open(part, DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = nxt
        return fd
    except BaseException:
        os.close(fd)
        raise


def copy_entry(root, dest, rel):
    parts = safe_parts(rel)
    if parts is None:
        return False
    parent_fd = open_parent(root, parts[:-1])
    try:
        leaf = parts[-1]
        st = os.lstat(leaf, dir_fd=parent_fd)
        out = os.path.join(dest, *parts)
        if stat.S_ISLNK(st.st_mode):
            os.makedirs(os.path.dirname(out), exist_ok=True)
            os.symlink(os.readlink(leaf, dir_fd=parent_fd), out)
            return True
        if not stat.S_ISREG(st.st_mode):
            return False
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
    finally:
        os.close(parent_fd)
    with os.fdopen(fd, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            return False
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with open(out, "wb") as target:
            if copy_stream(source, target, MAX_FILE_BYTES):
                return True
        os.unlink(out)
        return False


def main():
    listing, root, dest = sys.argv[1:4]
    root = os.path.realpath(root)
    with open(listing, "rb") as handle:
        entries = [e for e in handle.read().split(b"\0") if e]
    skipped = 0
    for raw in entries:
        try:
            copied = copy_entry(root, dest, os.fsdecode(raw))
        except OSError:
            copied = False
        if not copied:
            skipped += 1
    print(f"skipped {skipped}", file=sys.stderr)


main()
