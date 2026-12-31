//! The append-only write-ahead log: one `[len][bincode payload][crc32]` record per event.
//!
//! Every mutation is durable here before it touches memory, and the engine rebuilds its state
//! by replaying the log. A torn or corrupt record at the tail is a normal crash artifact:
//! replay stops there, and `open` truncates back to the last good record boundary so new
//! appends land on valid ground instead of behind bytes replay will never read past. A bad
//! record FOLLOWED by more data is mid-log corruption and a hard error, because silently
//! stopping there would drop acknowledged records.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::model::Event;

/// Upper bound on a single WAL record's payload. A serialized `Event` is at most a few kilobytes
/// (a label is capped at MAX_LABEL_LEN), so anything larger is a corrupt length prefix; replay
/// treats it as corruption instead of allocating up to 4 GiB from an untrusted u32.
const MAX_WAL_RECORD_BYTES: usize = 1 << 20; // 1 MiB

/// Bytes of framing around a payload: the u32 length prefix plus the u32 CRC suffix.
const RECORD_FRAMING_BYTES: usize = 8;

/// Marks a file as a deltat WAL. Records are bincode and carry no schema, so without this a
/// future format change would be read as garbage rather than refused.
const MAGIC: &[u8; 8] = b"DELTATWL";

/// On-disk format version. Bump it when the record encoding or the meaning of `Event` changes
/// in a way an older binary would misread.
///
/// Two classes of change, and only one of them needs this bumped:
/// - **Safe**: adding a new `Event` *variant* at the end. bincode indexes variants in declaration
///   order, so existing records keep their discriminants and a newer binary reads an older log
///   unchanged. It still needs a bump the moment such a record can be *written*, because an older
///   binary cannot decode a variant it does not have.
/// - **Breaking**: adding, removing or reordering a field inside an existing variant, or changing
///   what a field's value means (the pending ms to microsecond widening is this class). Records
///   before and after the change are indistinguishable by length or CRC, so nothing but this
///   version catches the difference.
///
/// `format_fingerprint` at the bottom of this file fails on either class under an unchanged version.
///
/// 2 added `HoldsCommitted` (MCP-K1). Every version-1 record decodes unchanged, so `open` migrates a
/// version-1 file by rewriting its header; a version-1 binary refuses the result.
const FORMAT_VERSION: u16 = 2;

/// Files written before 0.3.0 begin with a record instead of a header. They are format 0 by
/// definition: their records are identical to version 1's, only the self-identifying header is
/// missing.
const LEGACY_FORMAT_VERSION: u16 = 0;

/// Magic plus the version field. Records start here, so anything reaching for a record
/// byte by offset has to start from it.
const HEADER_BYTES: usize = MAGIC.len() + 2;

/// Where a file's records begin, and which format wrote them.
///
/// Files written before 0.3.0 begin with a record's length prefix instead of the magic. They stay
/// readable exactly as they are: an upgrade must never orphan data that is already on disk. The
/// version is returned rather than discarded so `scan` can branch on it and `open` can migrate.
fn read_header(reader: &mut (impl Read + Seek), file_len: u64) -> io::Result<(u64, u16)> {
    if file_len < HEADER_BYTES as u64 {
        return Ok((0, LEGACY_FORMAT_VERSION));
    }
    let mut head = [0u8; HEADER_BYTES];
    reader.read_exact(&mut head)?;
    if &head[..MAGIC.len()] != MAGIC {
        // A legacy file: those bytes were a record, so put them back before the caller reads.
        reader.seek(SeekFrom::Start(0))?;
        return Ok((0, LEGACY_FORMAT_VERSION));
    }
    let version = u16::from_le_bytes([head[MAGIC.len()], head[MAGIC.len() + 1]]);
    if version > FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "WAL is format version {version}, written by a newer deltat; this binary reads \
                 up to {FORMAT_VERSION}. Refusing to open it rather than misread your data: \
                 run the newer version, or move this file aside."
            ),
        ));
    }
    Ok((HEADER_BYTES as u64, version))
}

fn write_header(writer: &mut impl Write) -> io::Result<()> {
    writer.write_all(MAGIC)?;
    writer.write_all(&FORMAT_VERSION.to_le_bytes())
}

fn mid_log_corruption(offset: u64, what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "WAL corrupt at byte {offset}: {what}, but valid data follows; \
             refusing to silently drop acknowledged records"
        ),
    )
}

fn only_zeros_left(reader: &mut impl BufRead) -> io::Result<bool> {
    for byte in reader.bytes() {
        if byte? != 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

fn starts_with_a_record(bytes: &[u8]) -> bool {
    let Some((len, rest)) = bytes.split_first_chunk() else {
        return false;
    };
    let len = u32::from_le_bytes(*len) as usize;
    let Some((payload, rest)) = rest.split_at_checked(len) else {
        return false;
    };
    rest.starts_with(&crc32fast::hash(payload).to_le_bytes()) && bincode::deserialize::<Event>(payload).is_ok()
}

/// Encode a single event to [len][bincode][crc32] format.
fn encode_event(writer: &mut impl Write, event: &Event) -> io::Result<()> {
    let payload =
        bincode::serialize(event).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let len = payload.len() as u32;
    let crc = crc32fast::hash(&payload);
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(&payload)?;
    writer.write_all(&crc.to_le_bytes())?;
    Ok(())
}

/// Every wait for the disk goes through here, so that a test can go without.
fn fsync(file: &File) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_FSYNC.replace(false) {
        return Err(io::Error::other("injected fsync failure"));
    }
    #[cfg(test)]
    if NoFsync::active() {
        return Ok(());
    }
    file.sync_all()
}

/// Make the next fsync on this thread fail, after its bytes have reached the file: that is how a real
/// one fails.
#[cfg(test)]
pub(crate) fn fail_next_fsync() {
    FAIL_NEXT_FSYNC.set(true);
}

#[cfg(test)]
thread_local!(static FAIL_NEXT_FSYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

/// While this lives, logs written on this thread are not fsynced. For tests that restart thousands of
/// times: only a power loss tells the difference, and a restart inside one process has none.
#[cfg(test)]
pub(crate) struct NoFsync(());

#[cfg(test)]
thread_local!(static NO_FSYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

#[cfg(test)]
impl NoFsync {
    pub(crate) fn on_this_thread() -> Self {
        NO_FSYNC.set(true);
        Self(())
    }

    fn active() -> bool {
        NO_FSYNC.get()
    }
}

#[cfg(test)]
impl Drop for NoFsync {
    fn drop(&mut self) {
        NO_FSYNC.set(false);
    }
}

/// Append-only Write-Ahead Log.
///
/// Format per entry: `[u32: len][bincode: Event][u32: crc32]`
/// - `len` is the byte length of the bincode payload (not including the CRC).
/// - Truncated last entry (crash) is discarded on replay and cut off by `open`.
pub struct Wal {
    file: File,
    /// Records appended since the last flush.
    buffer: Vec<u8>,
    /// Where the last good flush ended. Bytes past it belong to nobody who was told "written".
    durable_len: u64,
    path: PathBuf,
    appends_since_compact: u64,
    /// Set when a flush failed, until `recover` has cut the file back, and when a compaction could
    /// not make its rename durable. Every append errors while poisoned, so nothing is ever
    /// acknowledged behind bytes replay will stop at.
    poisoned: bool,
}

impl Wal {
    /// Open (or create) the WAL file at `path`, truncating any torn or corrupt tail left by a
    /// crash back to the last good record boundary. Without the truncation every subsequent
    /// append would land AFTER the bad bytes and vanish on the next replay, which stops there.
    /// Errors on mid-log corruption, exactly like `replay`.
    pub fn open(path: &Path) -> io::Result<Self> {
        // The copy of a compaction the server was killed in: never read, and as big as the log.
        let _ = fs::remove_file(path.with_extension("wal.tmp"));
        let (events, scanned_len, version) = Self::scan(path)?;

        // Migrate an older-format file BEFORE it can take a single new record. Appending
        // current-format records behind an older header would leave a mixed file, and an older
        // binary reading that stops at the first record it cannot decode: mid-log it errors, but at
        // the tail `open` truncates the record away and fsyncs, destroying an acknowledged write.
        // Rewriting the whole file means a mixed one never exists. The rewrite goes through the
        // same temp-then-rename path as compaction, so a crash mid-upgrade leaves either the intact
        // old file or the intact new one.
        let valid_len = if version < FORMAT_VERSION && scanned_len > 0 {
            Self::write_compact_file(path, &events)?;
            fs::rename(path.with_extension("wal.tmp"), path)?;
            Self::sync_directory(path)?;
            fs::metadata(path)?.len()
        } else {
            scanned_len
        };

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        if file.metadata()?.len() > valid_len {
            file.set_len(valid_len)?;
            fsync(&file)?;
        }
        if file.metadata()?.len() == 0 {
            write_header(&mut file)?;
            fsync(&file)?;
            // Without this a power loss can take a new file away whole, records and all.
            Self::sync_directory(path)?;
        }
        Ok(Self {
            durable_len: file.metadata()?.len(),
            file,
            buffer: Vec::new(),
            path: path.to_path_buf(),
            appends_since_compact: 0,
            poisoned: false,
        })
    }

    /// Reset after a failed flush. Its records may be torn, or whole in the file and still not on
    /// disk, and their callers were told they failed either way. So the file goes back to where the
    /// last good flush ended, not to its last readable record. On failure the WAL stays poisoned.
    pub fn recover(&mut self) -> io::Result<()> {
        self.poisoned = true;
        self.buffer.clear();
        self.file.set_len(self.durable_len)?;
        fsync(&self.file)?;
        // For a swap whose rename is not durable yet (see `swap_compact_file`).
        Self::sync_directory(&self.path)?;
        self.poisoned = false;
        Ok(())
    }

    /// Append a single event to the WAL and fsync. Used by tests only.
    /// Production code uses `append_buffered` + `flush_sync` for group commit.
    #[cfg(test)]
    pub fn append(&mut self, event: &Event) -> io::Result<()> {
        self.append_buffered(event)?;
        self.flush_sync()
    }

    /// Append a single event to the buffer without writing or syncing.
    /// Call `flush_sync()` after the batch to durably commit all buffered events.
    pub fn append_buffered(&mut self, event: &Event) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("WAL poisoned by an earlier flush failure"));
        }
        encode_event(&mut self.buffer, event)?;
        self.appends_since_compact += 1;
        Ok(())
    }

    /// Write the buffer and fsync the file. A failure poisons the WAL until `recover`.
    pub fn flush_sync(&mut self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other("WAL poisoned by an earlier flush failure"));
        }
        self.poisoned = true;
        self.file.write_all(&self.buffer)?;
        fsync(&self.file)?;
        self.poisoned = false;
        self.durable_len += self.buffer.len() as u64;
        self.buffer.clear();
        Ok(())
    }

    /// Return the WAL file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Write compacted events to a temp file and fsync.
    /// This is the slow I/O phase. Call OUTSIDE the WAL lock.
    pub fn write_compact_file(path: &Path, events: &[Event]) -> io::Result<()> {
        let tmp_path = path.with_extension("wal.tmp");
        // The usual reason to fail is a full disk, and half a copy would keep it full.
        Self::write_log(&tmp_path, events).inspect_err(|_| {
            let _ = fs::remove_file(&tmp_path);
        })
    }

    fn write_log(path: &Path, events: &[Event]) -> io::Result<()> {
        let mut writer = BufWriter::new(File::create(path)?);
        write_header(&mut writer)?;
        for event in events {
            encode_event(&mut writer, event)?;
        }
        writer.flush()?;
        fsync(writer.get_ref())
    }

    /// Atomic swap: rename temp file over the WAL and reopen.
    /// This is fast. Call while holding the WAL lock.
    ///
    /// The new file is opened before the rename, so a failure up to there leaves the old file in
    /// place and in use. After the rename nothing may go to the old one: no restart reads it.
    pub fn swap_compact_file(&mut self) -> io::Result<()> {
        let file = OpenOptions::new().append(true).open(self.path.with_extension("wal.tmp"))?;
        let durable_len = file.metadata()?.len();
        fs::rename(self.path.with_extension("wal.tmp"), &self.path)?;
        self.file = file;
        self.durable_len = durable_len;
        self.buffer.clear();
        self.appends_since_compact = 0;
        // Poisoned until the rename is durable: a power loss could still bring the old file back,
        // without whatever was acknowledged into the new one. Clean after that, since the rewrite
        // also replaced any tail a failed flush left behind.
        self.poisoned = true;
        Self::sync_directory(&self.path)?;
        self.poisoned = false;
        Ok(())
    }

    /// Replace the WAL with a minimal set of events that recreates the current state.
    /// Convenience method that does both phases. Used by tests.
    #[cfg(test)]
    pub fn compact(&mut self, events: &[Event]) -> io::Result<()> {
        Self::write_compact_file(&self.path, events)?;
        self.swap_compact_file()
    }

    pub fn appends_since_compact(&self) -> u64 {
        self.appends_since_compact
    }

    /// Replay the WAL from disk, returning all valid events.
    /// A truncated/corrupt TAIL entry is silently discarded (crash artifact); a bad record
    /// followed by more data is mid-log corruption and errors instead of silently dropping
    /// everything after it.
    pub fn replay(path: &Path) -> io::Result<Vec<Event>> {
        Ok(Self::scan(path)?.0)
    }

    /// Make a rename over `path` durable.
    ///
    /// POSIX makes a rename durable only once the containing directory is synced; without that a
    /// power loss can resurrect the pre-rename inode, losing every record acked to the new file.
    /// Shared by compaction and by the format upgrade, which need identical guarantees.
    fn sync_directory(path: &Path) -> io::Result<()> {
        let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
        fsync(&File::open(dir.unwrap_or(Path::new(".")))?)
    }

    /// Walk the log, returning the events of the valid prefix, its byte length (the boundary `open`
    /// truncates to), and the format version that wrote it. Shared by `replay` and `open` so both
    /// agree on where valid data ends and what wrote it.
    fn scan(path: &Path) -> io::Result<(Vec<Event>, u64, u16)> {
        let file = match File::open(path) {
            Ok(f) => f,
            // A file that does not exist yet is about to be created at the current version, so
            // reporting anything older would ask `open` to migrate an empty log.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok((Vec::new(), 0, FORMAT_VERSION));
            }
            Err(e) => return Err(e),
        };
        let file_len = file.metadata()?.len();
        let mut reader = BufReader::new(file);
        let mut events = Vec::new();
        // The header is never truncated away: it is the floor of the valid prefix, not a record.
        let (header_len, version) = read_header(&mut reader, file_len)?;
        let mut valid_len: u64 = header_len;

        loop {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break, // clean EOF or torn tail
                Err(e) => return Err(e),
            }
            let len = u32::from_le_bytes(len_buf) as usize;
            // No record is empty. Zeros up to the end are what a power loss leaves where a file had
            // grown and its bytes had not been written yet.
            if len == 0 {
                if only_zeros_left(&mut reader)? {
                    break;
                }
                return Err(mid_log_corruption(valid_len, "record has no length"));
            }
            // Reject an implausible length before allocating, so a corrupt prefix cannot drive a
            // multi-gigabyte allocation ahead of the CRC check. The record's extent is unknowable,
            // so classify by size: a single torn append leaves at most one record's worth of bytes
            // past the last good boundary; anything larger cannot be a tail tear.
            if len > MAX_WAL_RECORD_BYTES {
                let remaining = file_len - valid_len;
                if remaining <= (RECORD_FRAMING_BYTES + MAX_WAL_RECORD_BYTES) as u64 {
                    break;
                }
                return Err(mid_log_corruption(valid_len, "implausible record length"));
            }

            let mut payload = vec![0u8; len];
            match reader.read_exact(&mut payload) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break, // torn tail
                Err(e) => return Err(e),
            }

            let mut crc_buf = [0u8; 4];
            match reader.read_exact(&mut crc_buf) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break, // torn tail
                Err(e) => return Err(e),
            }
            let stored_crc = u32::from_le_bytes(crc_buf);
            let computed_crc = crc32fast::hash(&payload);

            // This record's bytes were all present; whether a defect in it is a tolerable crash
            // artifact depends on whether it is the last thing in the file.
            let record_end = valid_len + (RECORD_FRAMING_BYTES + len) as u64;
            let at_tail = record_end == file_len;

            if stored_crc != computed_crc {
                if at_tail {
                    break; // torn tail write: the payload's sectors never all made it
                }
                return Err(mid_log_corruption(valid_len, "record fails its CRC"));
            }

            match bincode::deserialize::<Event>(&payload) {
                Ok(event) if event.spans_valid() => events.push(event),
                // A CRC-valid record whose span violates start < end is a crafted or corrupt
                // entry; bincode would otherwise admit it past Span::new's invariant.
                Ok(_) if at_tail => break,
                Ok(_) => return Err(mid_log_corruption(valid_len, "record has an invalid span")),
                Err(_) if at_tail => break, // corrupt payload
                Err(_) => return Err(mid_log_corruption(valid_len, "record fails to decode")),
            }
            valid_len = record_end;
        }

        // What is left was taken for the torn end of the last write, at most one record long. A crash
        // tears only the end, so an intact record in there means the length before it is damaged.
        let mut rest = Vec::new();
        reader.seek(SeekFrom::Start(valid_len))?;
        reader.read_to_end(&mut rest)?;
        if (1..rest.len()).any(|at| starts_with_a_record(&rest[at..])) {
            return Err(mid_log_corruption(valid_len, "damaged record length"));
        }

        Ok((events, valid_len, version))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ulid::Ulid;

    fn tmp_path(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("deltat_test_wal_{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        dir.join(name)
    }

    fn sample_event() -> Event {
        Event::ResourceCreated {
            id: Ulid::new(),
            parent_id: None,
            name: None,
            capacity: 1,
            buffer_after: None,
        }
    }

    /// Writes records with no header, the way every WAL written before 0.3.0 looks on disk.
    fn write_legacy_wal(path: &Path, events: &[Event]) {
        let file = File::create(path).unwrap();
        let mut writer = BufWriter::new(file);
        for e in events {
            encode_event(&mut writer, e).unwrap();
        }
        writer.flush().unwrap();
    }

    fn head_bytes(path: &Path, n: usize) -> Vec<u8> {
        let mut buf = vec![0u8; n];
        let mut f = File::open(path).unwrap();
        f.read_exact(&mut buf).unwrap();
        buf
    }

    #[test]
    fn a_new_wal_starts_with_a_versioned_header() {
        let path = tmp_path("header_new.wal");
        let _ = fs::remove_file(&path);

        let event = sample_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&event).unwrap();
        }

        let head = head_bytes(&path, HEADER_BYTES);
        assert_eq!(&head[..MAGIC.len()], MAGIC, "the file must be self-identifying");
        assert_eq!(
            u16::from_le_bytes([head[8], head[9]]),
            FORMAT_VERSION,
            "the header must carry the format version"
        );
        assert_eq!(Wal::replay(&path).unwrap(), vec![event]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_headerless_wal_from_an_older_release_still_replays() {
        let path = tmp_path("header_legacy.wal");
        let _ = fs::remove_file(&path);

        let events = vec![sample_event(), sample_event()];
        write_legacy_wal(&path, &events);
        assert_eq!(Wal::replay(&path).unwrap(), events, "existing data must survive the upgrade");

        // Reopening must not truncate the headerless records or prepend a header mid-file.
        let appended = sample_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&appended).unwrap();
        }
        let mut expected = events;
        expected.push(appended);
        assert_eq!(Wal::replay(&path).unwrap(), expected);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_wal_written_by_a_newer_deltat_is_refused() {
        let path = tmp_path("header_future.wal");
        let _ = fs::remove_file(&path);

        let mut file = File::create(&path).unwrap();
        file.write_all(MAGIC).unwrap();
        file.write_all(&(FORMAT_VERSION + 1).to_le_bytes()).unwrap();
        file.sync_all().unwrap();

        for err in [Wal::replay(&path).unwrap_err(), Wal::open(&path).map(|_| ()).unwrap_err()] {
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            let msg = err.to_string();
            assert!(
                msg.contains("newer") && msg.contains(&(FORMAT_VERSION + 1).to_string()),
                "the error must name the format it cannot read, got {msg:?}"
            );
        }

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn compaction_writes_the_header() {
        let path = tmp_path("header_compact.wal");
        let _ = fs::remove_file(&path);

        let events = vec![sample_event()];
        write_legacy_wal(&path, &events);

        let mut wal = Wal::open(&path).unwrap();
        wal.compact(&events).unwrap();

        assert_eq!(&head_bytes(&path, MAGIC.len()), MAGIC, "compaction migrates a legacy file");
        assert_eq!(Wal::replay(&path).unwrap(), events);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn opening_an_older_format_wal_upgrades_the_whole_file() {
        // The hazard this closes: appending current-format records behind an older header leaves a
        // MIXED file. An older binary reads it happily up to the first record it cannot decode, and
        // if that record is the last one, `open` truncates it away and fsyncs the loss. Upgrading
        // the entire file before it takes a single new record means a mixed file never exists.
        let path = tmp_path("upgrade_on_open.wal");
        let _ = fs::remove_file(&path);

        let events = vec![sample_event(), sample_event()];
        write_legacy_wal(&path, &events);

        let _wal = Wal::open(&path).unwrap();

        let head = head_bytes(&path, HEADER_BYTES);
        assert_eq!(&head[..MAGIC.len()], MAGIC, "an opened legacy file must carry the magic");
        assert_eq!(
            u16::from_le_bytes([head[8], head[9]]),
            FORMAT_VERSION,
            "and must be stamped with the current format version"
        );
        assert_eq!(Wal::replay(&path).unwrap(), events, "every record must survive the upgrade");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_version_1_wal_upgrades_and_then_takes_a_holds_committed_record() {
        // 0.3.0 writes version 1. Version 2 only adds HoldsCommitted, so every version-1 record
        // decodes unchanged: opening restamps the header, keeps every record, and only then can a
        // record a version-1 binary cannot read land behind them.
        let path = tmp_path("v1_to_v2.wal");
        let _ = fs::remove_file(&path);
        let v1_records = vec![sample_event(), sample_event()];
        {
            let mut f = BufWriter::new(File::create(&path).unwrap());
            f.write_all(MAGIC).unwrap();
            f.write_all(&1u16.to_le_bytes()).unwrap();
            for e in &v1_records {
                encode_event(&mut f, e).unwrap();
            }
            f.flush().unwrap();
        }

        let commit = Event::HoldsCommitted {
            commits: vec![crate::model::HoldCommit {
                hold_id: Ulid::new(),
                booking_id: Ulid::new(),
                resource_id: Ulid::new(),
                span: crate::model::Span::new(1000, 2000),
                label: None,
            }],
        };
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&commit).unwrap();
        }

        let head = head_bytes(&path, HEADER_BYTES);
        assert_eq!(u16::from_le_bytes([head[8], head[9]]), FORMAT_VERSION);
        let mut expected = v1_records;
        expected.push(commit);
        assert_eq!(Wal::replay(&path).unwrap(), expected);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn upgrading_keeps_every_committed_record_when_the_old_tail_was_torn() {
        // A crash left a partial record on the legacy file. The upgrade must carry the committed
        // records across and drop only the tear, never the other way round.
        let path = tmp_path("upgrade_torn_tail.wal");
        let _ = fs::remove_file(&path);

        let events = vec![sample_event(), sample_event()];
        write_legacy_wal(&path, &events);
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[7u8; 6]).unwrap();
        }

        let appended = sample_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&appended).unwrap();
        }

        let mut expected = events;
        expected.push(appended);
        assert_eq!(Wal::replay(&path).unwrap(), expected);
        assert_eq!(&head_bytes(&path, MAGIC.len()), MAGIC);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn upgrading_leaves_no_temp_file_behind() {
        let path = tmp_path("upgrade_no_tmp.wal");
        let _ = fs::remove_file(&path);

        write_legacy_wal(&path, &[sample_event()]);
        let _wal = Wal::open(&path).unwrap();

        assert!(!path.with_extension("wal.tmp").exists(), "the upgrade must rename, not leave a temp");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn opening_a_current_format_wal_does_not_rewrite_it() {
        // The upgrade is a one-time cost on an old file, not something every open pays. Reopening a
        // current-format WAL must leave its bytes exactly as they were.
        let path = tmp_path("no_needless_rewrite.wal");
        let _ = fs::remove_file(&path);

        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&sample_event()).unwrap();
        }
        let before = fs::read(&path).unwrap();

        let _wal = Wal::open(&path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), before, "an already-current WAL must be left alone");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn scan_reports_the_format_version_it_read() {
        // `read_header` used to parse the version and throw it away, so `scan` could not branch on
        // it and no migration could ever be written. Reading it back is the hook everything else
        // hangs off.
        let legacy = tmp_path("version_legacy.wal");
        let current = tmp_path("version_current.wal");
        let _ = fs::remove_file(&legacy);
        let _ = fs::remove_file(&current);

        write_legacy_wal(&legacy, &[sample_event()]);
        assert_eq!(Wal::scan(&legacy).unwrap().2, LEGACY_FORMAT_VERSION);

        {
            let mut wal = Wal::open(&current).unwrap();
            wal.append(&sample_event()).unwrap();
        }
        assert_eq!(Wal::scan(&current).unwrap().2, FORMAT_VERSION);

        let _ = fs::remove_file(&legacy);
        let _ = fs::remove_file(&current);
    }

    #[test]
    fn append_and_replay() {
        let path = tmp_path("append_and_replay.wal");
        let _ = fs::remove_file(&path);

        let events = vec![
            Event::ResourceCreated {
                id: Ulid::new(),
                parent_id: None,
                name: None,
                capacity: 1,
                buffer_after: None,
            },
            Event::RuleAdded {
                id: Ulid::new(),
                resource_id: Ulid::new(),
                span: crate::model::Span::new(1000, 2000),
                blocking: false,
            },
        ];

        {
            let mut wal = Wal::open(&path).unwrap();
            for e in &events {
                wal.append(e).unwrap();
            }
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed, events);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn replay_handles_truncation() {
        let path = tmp_path("truncation.wal");
        let _ = fs::remove_file(&path);

        let event = Event::ResourceCreated {
            id: Ulid::new(),
            parent_id: None,
            name: None,
            capacity: 1,
            buffer_after: None,
        };

        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&event).unwrap();
        }

        // Append garbage to simulate a truncated second entry
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0u8; 6]).unwrap(); // partial length + some bytes
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0], event);

        let _ = fs::remove_file(&path);
    }

    /// Write one raw `[len][payload][crc]` record, with an optional CRC override to corrupt it.
    fn write_raw_record(f: &mut impl Write, event: &Event, crc_override: Option<u32>) {
        let payload = bincode::serialize(event).unwrap();
        let len = payload.len() as u32;
        let crc = crc_override.unwrap_or_else(|| crc32fast::hash(&payload));
        f.write_all(&len.to_le_bytes()).unwrap();
        f.write_all(&payload).unwrap();
        f.write_all(&crc.to_le_bytes()).unwrap();
    }

    fn create_event() -> Event {
        Event::ResourceCreated {
            id: Ulid::new(),
            parent_id: None,
            name: None,
            capacity: 1,
            buffer_after: None,
        }
    }

    #[test]
    fn open_truncates_torn_tail_so_later_appends_survive_replay() {
        // The broken cycle: crash leaves a partial record at the tail, restart appends past it,
        // and every later replay stops at the tear, losing the acknowledged appends. Open must
        // truncate back to the last good record boundary so new appends land on valid ground.
        let path = tmp_path("torn_tail_reopen.wal");
        let _ = fs::remove_file(&path);

        let first = create_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&first).unwrap();
        }
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[7u8; 6]).unwrap(); // partial record: torn mid-flush crash
        }

        let second = create_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&second).unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed, vec![first, second]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn open_truncates_crc_corrupt_tail_record() {
        // A fully written record whose payload bytes were torn (CRC fails) at end-of-file is the
        // same crash artifact as a partial record: truncate it and keep appending.
        let path = tmp_path("crc_tail_reopen.wal");
        let _ = fs::remove_file(&path);

        let first = create_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&first).unwrap();
        }
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            write_raw_record(&mut f, &create_event(), Some(0xDEAD_BEEF));
        }

        let second = create_event();
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&second).unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed, vec![first, second]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn recover_discards_buffered_bytes_and_truncates_the_tear() {
        // The no-crash poisoning path: a flush fails mid-write, leaving torn bytes on disk and
        // unflushed bytes in the buffer whose callers were already told they are lost. Recover
        // must discard both so the next acknowledged append survives replay.
        let path = tmp_path("recover_flush_failure.wal");
        let _ = fs::remove_file(&path);

        let first = create_event();
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&first).unwrap();

        // Torn bytes reached the file behind the writer (the failed flush's partial write)...
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[7u8; 6]).unwrap();
        }
        // ...and the failed batch's records are still sitting in the buffer.
        wal.append_buffered(&create_event()).unwrap();

        wal.recover().unwrap();

        let second = create_event();
        wal.append(&second).unwrap();
        drop(wal);

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed, vec![first, second]);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_record_whose_flush_failed_is_gone_after_recovery() {
        // The bytes of a failed flush can be whole in the file. Its callers were told it failed, and
        // the disk may still lose them, so they must not come back as records.
        let path = tmp_path("failed_fsync.wal");
        let _ = fs::remove_file(&path);
        let (first, failed, second) = (create_event(), create_event(), create_event());
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&first).unwrap();

        fail_next_fsync();
        wal.append(&failed).unwrap_err();
        wal.append(&second).expect_err("no write is accepted before the recovery");
        wal.recover().unwrap();
        wal.append(&second).unwrap();

        assert_eq!(Wal::replay(&path).unwrap(), vec![first, second]);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_damaged_length_before_intact_records_is_refused_and_nothing_is_cut_off() {
        // A length that points past the end of the file looks like a torn last record. Taking it for
        // one would cut off every record behind it, all of them acknowledged.
        let path = tmp_path("damaged_length.wal");
        for damaged_len in [5_000u32, u32::MAX] {
            let _ = fs::remove_file(&path);
            {
                let mut wal = Wal::open(&path).unwrap();
                for _ in 0..5 {
                    wal.append(&create_event()).unwrap();
                }
            }
            let mut bytes = fs::read(&path).unwrap();
            let record = (bytes.len() - HEADER_BYTES) / 5;
            let second = HEADER_BYTES + record;
            bytes[second..second + 4].copy_from_slice(&damaged_len.to_le_bytes());
            fs::write(&path, &bytes).unwrap();

            assert_eq!(Wal::replay(&path).unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert!(Wal::open(&path).is_err());
            assert_eq!(fs::read(&path).unwrap(), bytes, "a refused log must stay as it was");
        }
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn zeros_left_at_the_end_by_a_power_loss_are_cut_off() {
        // A file system can keep the new length of a file and lose the bytes, which then read as zeros.
        let path = tmp_path("zero_tail.wal");
        let _ = fs::remove_file(&path);
        let (first, second) = (create_event(), create_event());
        Wal::open(&path).unwrap().append(&first).unwrap();
        OpenOptions::new().append(true).open(&path).unwrap().write_all(&[0u8; 4096]).unwrap();

        Wal::open(&path).unwrap().append(&second).unwrap();
        assert_eq!(Wal::replay(&path).unwrap(), vec![first, second]);

        // Zeros with a record behind them are a hole in the log, not its end.
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0u8; 4096]).unwrap();
        write_raw_record(&mut f, &create_event(), None);
        assert!(Wal::open(&path).is_err());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn a_compaction_that_did_not_finish_leaves_no_copy_behind() {
        let path = tmp_path("unfinished_compaction.wal");
        let _ = fs::remove_file(&path);
        let copy = path.with_extension("wal.tmp");
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&create_event()).unwrap();

        // It failed, as on a full disk, which half a copy would keep full.
        fail_next_fsync();
        Wal::write_compact_file(&path, &[create_event()]).unwrap_err();
        assert!(!copy.exists(), "a failed compaction left its copy");

        // The server was killed in the middle of one.
        fs::write(&copy, b"half a copy").unwrap();
        drop(wal);
        Wal::open(&path).unwrap();
        assert!(!copy.exists(), "the copy of a killed compaction outlived the restart");
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn replay_errors_on_mid_log_corruption() {
        // A bad record FOLLOWED by valid data is not a crash artifact: silently stopping there
        // would drop acknowledged records that replayed fine yesterday. Hard error instead.
        let path = tmp_path("mid_log_corruption.wal");
        let _ = fs::remove_file(&path);

        {
            let mut f = File::create(&path).unwrap();
            write_raw_record(&mut f, &create_event(), None);
            write_raw_record(&mut f, &create_event(), Some(0xDEAD_BEEF)); // corrupt middle
            write_raw_record(&mut f, &create_event(), None); // valid data after it
        }

        let err = Wal::replay(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        // Open must refuse too: appending past mid-log corruption is never safe.
        assert!(Wal::open(&path).is_err());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn replay_nonexistent_file() {
        let path = tmp_path("nonexistent.wal");
        let _ = fs::remove_file(&path);
        let replayed = Wal::replay(&path).unwrap();
        assert!(replayed.is_empty());
    }

    #[test]
    fn replay_corrupt_crc() {
        let path = tmp_path("corrupt_crc.wal");
        let _ = fs::remove_file(&path);

        let event = Event::ResourceDeleted { id: Ulid::new() };

        // Manually write an entry with bad CRC
        {
            let payload = bincode::serialize(&event).unwrap();
            let len = payload.len() as u32;
            let bad_crc: u32 = 0xDEADBEEF;

            let mut f = File::create(&path).unwrap();
            f.write_all(&len.to_le_bytes()).unwrap();
            f.write_all(&payload).unwrap();
            f.write_all(&bad_crc.to_le_bytes()).unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert!(replayed.is_empty());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn replay_rejects_oversized_length_prefix() {
        let path = tmp_path("oversized_len.wal");
        let _ = fs::remove_file(&path);

        // A corrupt length prefix far larger than any real record must be rejected before any
        // allocation, not drive a multi-gigabyte vec.
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(&u32::MAX.to_le_bytes()).unwrap();
            f.write_all(b"trailing").unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert!(replayed.is_empty());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn replay_rejects_inverted_span_record() {
        let path = tmp_path("inverted_span.wal");
        let _ = fs::remove_file(&path);

        // A CRC-valid record whose span violates start < end (the engine never writes this, but a
        // crafted or corrupt WAL could): replay must reject it rather than admit an inverted span.
        let event = Event::BookingConfirmed {
            id: Ulid::new(),
            resource_id: Ulid::new(),
            span: crate::model::Span { start: 2000, end: 1000 },
            label: None,
        };
        {
            let payload = bincode::serialize(&event).unwrap();
            let len = payload.len() as u32;
            let crc = crc32fast::hash(&payload);
            let mut f = File::create(&path).unwrap();
            f.write_all(&len.to_le_bytes()).unwrap();
            f.write_all(&payload).unwrap();
            f.write_all(&crc.to_le_bytes()).unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert!(replayed.is_empty());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn compact_reduces_wal() {
        let path = tmp_path("compact_reduce.wal");
        let _ = fs::remove_file(&path);

        let rid = Ulid::new();
        let rule_id = Ulid::new();

        // Write many events: create, add rule, remove rule, add again
        {
            let mut wal = Wal::open(&path).unwrap();
            wal.append(&Event::ResourceCreated {
                id: rid,
                parent_id: None,
                name: Some("Room".into()),
                capacity: 1,
                buffer_after: None,
            }).unwrap();
            wal.append(&Event::RuleAdded {
                id: rule_id,
                resource_id: rid,
                span: crate::model::Span::new(0, 1000),
                blocking: false,
            }).unwrap();
            wal.append(&Event::RuleRemoved { id: rule_id, resource_id: rid }).unwrap();
            // 10 more churn events
            for _ in 0..10 {
                let tmp_id = Ulid::new();
                wal.append(&Event::RuleAdded {
                    id: tmp_id,
                    resource_id: rid,
                    span: crate::model::Span::new(0, 500),
                    blocking: false,
                }).unwrap();
                wal.append(&Event::RuleRemoved { id: tmp_id, resource_id: rid }).unwrap();
            }
        }

        let before = fs::metadata(&path).unwrap().len();
        assert!(before > 0);

        // Compact: final state is just the resource (no rules)
        let compacted_events = vec![Event::ResourceCreated {
            id: rid,
            parent_id: None,
            name: Some("Room".into()),
            capacity: 1,
            buffer_after: None,
        }];

        {
            let mut wal = Wal::open(&path).unwrap();
            wal.compact(&compacted_events).unwrap();
        }

        let after = fs::metadata(&path).unwrap().len();
        assert!(after < before, "compacted WAL should be smaller: {after} < {before}");

        // Replay should produce just the one event
        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed, compacted_events);

        let _ = fs::remove_file(&path);
    }

    /// A swap that fails must leave the log either usable or refusing writes. Going on with the old
    /// file after the rename would acknowledge writes into a file no restart ever reads.
    #[cfg(unix)]
    #[test]
    fn a_failed_swap_never_acknowledges_a_write_that_a_restart_loses() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |path: &Path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        let dir = tmp_path("swap_failure");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tenant.wal");
        let tmp = path.with_extension("wal.tmp");
        let (first, second, third) = (sample_event(), sample_event(), sample_event());
        let mut wal = Wal::open(&path).unwrap();
        wal.append(&first).unwrap();

        // The new file cannot be written to: the old one stays in place and in use.
        Wal::write_compact_file(&path, std::slice::from_ref(&first)).unwrap();
        set_mode(&tmp, 0o444);
        wal.swap_compact_file().expect_err("the new file is read-only");
        wal.append(&second).unwrap();
        assert_eq!(Wal::replay(&path).unwrap(), vec![first.clone(), second.clone()]);
        fs::remove_file(&tmp).unwrap();

        // The rename works but the directory cannot be opened to make it durable.
        Wal::write_compact_file(&path, &[first.clone(), second.clone()]).unwrap();
        set_mode(&dir, 0o300);
        let swapped = wal.swap_compact_file();
        let appended = wal.append(&third);
        set_mode(&dir, 0o700);
        swapped.expect_err("the directory is unreadable");
        appended.expect_err("a rename that may not survive a power loss takes no more writes");

        wal.recover().unwrap();
        wal.append(&third).unwrap();
        assert_eq!(Wal::replay(&path).unwrap(), vec![first, second, third]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn compact_then_append() {
        let path = tmp_path("compact_append.wal");
        let _ = fs::remove_file(&path);

        let rid = Ulid::new();
        let compacted = vec![Event::ResourceCreated {
            id: rid,
            parent_id: None,
            name: None,
            capacity: 1,
            buffer_after: None,
        }];

        let new_event = Event::RuleAdded {
            id: Ulid::new(),
            resource_id: rid,
            span: crate::model::Span::new(1000, 2000),
            blocking: false,
        };

        {
            let mut wal = Wal::open(&path).unwrap();
            // Seed some data
            wal.append(&compacted[0]).unwrap();
            // Compact
            wal.compact(&compacted).unwrap();
            // Append new event after compaction
            wal.append(&new_event).unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0], compacted[0]);
        assert_eq!(replayed[1], new_event);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn append_buffered_then_flush_sync() {
        let path = tmp_path("buffered_flush.wal");
        let _ = fs::remove_file(&path);

        let events: Vec<Event> = (0..5)
            .map(|_| Event::ResourceCreated {
                id: Ulid::new(),
                parent_id: None,
                name: None,
                capacity: 1,
                buffer_after: None,
            })
            .collect();

        {
            let mut wal = Wal::open(&path).unwrap();
            for e in &events {
                wal.append_buffered(e).unwrap();
            }
            assert_eq!(wal.appends_since_compact(), 5);
            wal.flush_sync().unwrap();
        }

        let replayed = Wal::replay(&path).unwrap();
        assert_eq!(replayed, events);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn tmp_path_dir_is_namespaced_per_process() {
        // Two cargo test processes sharing one dir delete and replay each other's files.
        let path = tmp_path("pid_probe.wal");
        let dir = path.parent().unwrap().file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            dir.contains(&std::process::id().to_string()),
            "wal test dir {dir} is shared across processes"
        );
    }
}

/// Pins the on-disk encoding of every `Event` variant, so the `FORMAT_VERSION` rule above is
/// checked by a machine instead of remembered (one-way door 5 in `docs/AUDIT-2026-08-26.md`).
///
/// A record carries no schema. A field added, removed, reordered or retyped inside a variant
/// decodes as garbage, or as different valid data, and nothing but the version tells the two
/// apart. So the encoding table is pinned twice: each variant's exact bytes, and a digest of the
/// whole table per `FORMAT_VERSION`. Changing the table under an unchanged version fails.
#[cfg(test)]
mod format_fingerprint {
    use super::*;
    use crate::model::{HoldCommit, Span};
    use ulid::Ulid;

    /// The encoding table's digest at each `FORMAT_VERSION`. Append-only: an entry describes data
    /// already on someone's disk, so editing a shipped one hides exactly the change it records.
    /// Version 0 (headerless, before 0.3.0) and 1 differ only in the file header, not the records.
    /// Version 2 adds `HoldsCommitted` (MCP-K1); every earlier variant encodes as in version 1.
    const FORMAT_HISTORY: &[(u16, u32)] = &[(0, 193150730), (1, 193150730), (2, 1880441572)];

    /// One sample per variant and its golden bincode payload. Every field gets a distinct,
    /// non-default value (`Some` rather than `None`), so a swapped or retyped field moves bytes.
    ///
    /// The macro also emits a match over `Event` with no wildcard: a new variant fails to compile
    /// until it has a row here. Add it at the end of `Event` (bincode numbers variants by
    /// position), and bump `FORMAT_VERSION` before anything can write it, because an older binary
    /// cannot decode a variant it does not have.
    macro_rules! goldens {
        ($($variant:ident { $($field:ident: $value:expr),* $(,)? } => $hex:literal,)*) => {
            fn goldens() -> Vec<(&'static str, Event, &'static str)> {
                vec![$((stringify!($variant), Event::$variant { $($field: $value),* }, $hex)),*]
            }

            fn has_a_golden(event: &Event) {
                match event {
                    $(Event::$variant { .. } => {})*
                }
            }
        };
    }

    fn id(n: u128) -> Ulid {
        Ulid::from(n)
    }

    goldens! {
        ResourceCreated { id: id(1), parent_id: Some(id(2)), name: Some("room".into()), capacity: 3, buffer_after: Some(4) }
            => "000000001a000000000000003030303030303030303030303030303030303030303030303031011a000000000000003030303030303030303030303030303030303030303030303032010400000000000000726f6f6d03000000010400000000000000",
        ResourceUpdated { id: id(5), name: Some(Some("hall".into())), capacity: Some(6), buffer_after: Some(Some(7)) }
            => "010000001a0000000000000030303030303030303030303030303030303030303030303030350101040000000000000068616c6c010600000001010700000000000000",
        ResourceDeleted { id: id(8) }
            => "020000001a000000000000003030303030303030303030303030303030303030303030303038",
        RuleAdded { id: id(9), resource_id: id(10), span: Span { start: 11, end: 12 }, blocking: true }
            => "030000001a0000000000000030303030303030303030303030303030303030303030303030391a0000000000000030303030303030303030303030303030303030303030303030410b000000000000000c0000000000000001",
        RuleUpdated { id: id(13), resource_id: id(14), span: Span { start: 15, end: 16 }, blocking: true }
            => "040000001a0000000000000030303030303030303030303030303030303030303030303030441a0000000000000030303030303030303030303030303030303030303030303030450f00000000000000100000000000000001",
        RuleRemoved { id: id(17), resource_id: id(18) }
            => "050000001a0000000000000030303030303030303030303030303030303030303030303030481a00000000000000303030303030303030303030303030303030303030303030304a",
        HoldPlaced { id: id(19), resource_id: id(20), span: Span { start: 21, end: 22 }, expires_at: 23 }
            => "060000001a00000000000000303030303030303030303030303030303030303030303030304b1a00000000000000303030303030303030303030303030303030303030303030304d150000000000000016000000000000001700000000000000",
        HoldReleased { id: id(24), resource_id: id(25) }
            => "070000001a0000000000000030303030303030303030303030303030303030303030303030521a000000000000003030303030303030303030303030303030303030303030303053",
        BookingConfirmed { id: id(26), resource_id: id(27), span: Span { start: 28, end: 29 }, label: Some("seat".into()) }
            => "080000001a0000000000000030303030303030303030303030303030303030303030303030541a0000000000000030303030303030303030303030303030303030303030303030561c000000000000001d0000000000000001040000000000000073656174",
        BookingCancelled { id: id(30), resource_id: id(31) }
            => "090000001a0000000000000030303030303030303030303030303030303030303030303030591a00000000000000303030303030303030303030303030303030303030303030305a",
        HoldsCommitted { commits: vec![HoldCommit { hold_id: id(32), booking_id: id(33), resource_id: id(34), span: Span { start: 35, end: 36 }, label: Some("kit".into()) }] }
            => "0a00000001000000000000001a0000000000000030303030303030303030303030303030303030303030303031301a0000000000000030303030303030303030303030303030303030303030303031311a000000000000003030303030303030303030303030303030303030303030303132230000000000000024000000000000000103000000000000006b6974",
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn table_digest(rows: &[(&str, String)]) -> u32 {
        let table: String = rows.iter().map(|(name, hex)| format!("{name}={hex};")).collect();
        crc32fast::hash(table.as_bytes())
    }

    #[test]
    fn every_event_variant_encodes_exactly_as_pinned() {
        let actual: Vec<(&str, String)> = goldens()
            .into_iter()
            .map(|(name, event, _)| {
                has_a_golden(&event);
                (name, hex(&bincode::serialize(&event).unwrap()))
            })
            .collect();
        let mismatched: Vec<(&str, &str, &str)> = goldens()
            .iter()
            .zip(&actual)
            .filter(|((_, _, golden), (_, now))| golden != now)
            .map(|((name, _, golden), (_, now))| (*name, *golden, now.as_str()))
            .collect();
        let (unpinned, drifted): (Vec<_>, Vec<_>) =
            mismatched.into_iter().partition(|(_, golden, _)| golden.is_empty());
        let show = |rows: &[(&str, &str, &str)]| {
            rows.iter()
                .map(|(name, golden, now)| format!("  {name}\n    pinned {golden}\n    now    {now}"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        assert!(
            drifted.is_empty(),
            "The WAL encoding of these Event variants changed:\n{}\n\n\
             A record on disk carries no schema, so this is a breaking format change unless you \
             meant none. If you did not mean one, revert the change to the Event type. If you did: \
             bump FORMAT_VERSION in src/wal.rs, teach Wal::scan to decode the old shape for older \
             versions (it decodes every record with today's Event), then paste the new bytes above \
             and append the new digest that every_format_version_pins_its_encoding_table prints.",
            show(&drifted)
        );
        assert!(
            unpinned.is_empty(),
            "These Event variants have no pinned bytes yet:\n{}\n\n\
             Paste each `now` value in as its golden. A new variant also needs a FORMAT_VERSION bump \
             before anything can write it; every_format_version_pins_its_encoding_table says which.",
            show(&unpinned)
        );
    }

    #[test]
    fn every_format_version_pins_its_encoding_table() {
        let rows: Vec<(&str, String)> =
            goldens().into_iter().map(|(name, _, golden)| (name, golden.to_string())).collect();
        let digest = table_digest(&rows);
        match FORMAT_HISTORY.iter().find(|(version, _)| *version == FORMAT_VERSION) {
            None => panic!(
                "FORMAT_VERSION {FORMAT_VERSION} has no FORMAT_HISTORY entry. Append \
                 ({FORMAT_VERSION}, {digest}) to FORMAT_HISTORY in src/wal.rs."
            ),
            Some((_, pinned)) => assert_eq!(
                *pinned,
                digest,
                "The Event encoding table no longer matches what FORMAT_VERSION {FORMAT_VERSION} \
                 pins. A variant was added or an encoding changed, and an older binary would misread \
                 or truncate the new records. Bump FORMAT_VERSION in src/wal.rs to {next} and append \
                 ({next}, {digest}) to FORMAT_HISTORY. Never edit an existing entry.",
                next = FORMAT_VERSION + 1,
            ),
        }
    }

    #[test]
    fn format_history_is_append_only_and_ends_at_the_current_version() {
        let versions: Vec<u16> = FORMAT_HISTORY.iter().map(|(v, _)| *v).collect();
        assert!(
            versions.windows(2).all(|w| w[0] < w[1]),
            "FORMAT_HISTORY must list versions in increasing order: {versions:?}"
        );
        assert_eq!(
            versions.last(),
            Some(&FORMAT_VERSION),
            "FORMAT_HISTORY must end at FORMAT_VERSION {FORMAT_VERSION}, so the current table is \
             the one pinned"
        );
    }
}
