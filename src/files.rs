//! SQLite opens its files here without access times.
//!
//! With `relatime`, the usual mount option, the first read after a write notes the time of access, and that note waits
//! for the file system's journal: while a disk stalls, readers of a database hang although all they read is in memory.
//! `O_NOATIME` on the files themselves needs no mount option. Only their owner may set it; for anyone else the file is
//! opened as before.
use rusqlite::ffi;
use std::{ffi::c_char, ffi::c_int, sync::Once};

/// Before the first connection of the process; later calls do nothing. Everything SQLite opens from then on: databases,
/// WAL and shared memory, also those the application opens itself.
pub fn without_access_times() {
    static ONCE: Once = Once::new();
    #[cfg(target_os = "linux")]
    ONCE.call_once(|| {
        type Open = unsafe extern "C" fn(*const c_char, c_int, c_int) -> c_int;
        let open: Open = open_noatime;
        // SAFETY: SQLite's documented way to replace a system call of its VFS, with a function of the type it calls
        // "open" by. The VFS lives as long as the process.
        let set = unsafe {
            let vfs = ffi::sqlite3_vfs_find(std::ptr::null());
            (!vfs.is_null())
                .then(|| (*vfs).xSetSystemCall)
                .flatten()
                .map(|set| {
                    set(
                        vfs,
                        c"open".as_ptr(),
                        Some(std::mem::transmute::<Open, unsafe extern "C" fn()>(open)),
                    )
                })
        };
        if set != Some(ffi::SQLITE_OK) {
            tracing::warn!("SQLite's files are opened with access times");
        }
    });
    #[cfg(not(target_os = "linux"))]
    ONCE.call_once(|| ());
}

#[cfg(target_os = "linux")]
unsafe extern "C" fn open_noatime(path: *const c_char, flags: c_int, mode: c_int) -> c_int {
    // SAFETY: the arguments SQLite would give open(2) itself.
    unsafe {
        let fd = libc::open(path, flags | libc::O_NOATIME, mode as libc::c_uint);
        // Not the owner's process. SQLite reads errno after a failure, so the last call decides.
        if fd < 0 && *libc::__errno_location() == libc::EPERM {
            return libc::open(path, flags, mode as libc::c_uint);
        }
        fd
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn sqlite_opens_its_files_without_access_times() {
    without_access_times();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("x.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(x); INSERT INTO t VALUES(1)")
        .unwrap();
    let mut open = 0;
    for fd in std::fs::read_dir("/proc/self/fd").unwrap() {
        let fd = fd.unwrap();
        let Ok(to) = std::fs::read_link(fd.path()) else {
            continue;
        };
        if to.starts_with(dir.path()) {
            let info = std::path::Path::new("/proc/self/fdinfo").join(fd.file_name());
            let info = std::fs::read_to_string(info).unwrap();
            let flags = info.lines().find_map(|l| l.strip_prefix("flags:")).unwrap();
            let flags = i32::from_str_radix(flags.trim(), 8).unwrap();
            assert!(flags & libc::O_NOATIME != 0, "{to:?}: {flags:o}");
            open += 1;
        }
    }
    assert_eq!(open, 3, "database, WAL and shared memory");
}
