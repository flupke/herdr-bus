use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use jiff::Timestamp;
use rusqlite::{Transaction, params};
use serde::Serialize;

use crate::codec::{parsed, parsed_or_null};
use crate::schema::wait_for_lock;
use crate::{Bus, ConnectionId, Error, Result, Seq, TAP};

const BATCH: i64 = 500;
const PAUSE: Duration = Duration::from_millis(20);
const EMPTYING_WAIT: Duration = Duration::from_secs(1);

/// What a prune deleted, or would delete on a dry run, and what holds the rest back.
#[derive(Clone, Debug, Serialize)]
pub struct Pruned {
    pub dry_run: bool,
    /// The messages it deleted, or would delete on a dry run.
    pub deleted: u64,
    /// The connections that keep messages older than the margin, by id.
    pub held: Vec<Held>,
    pub file: BusFile,
}

/// A connection that has not acknowledged some messages older than the margin, which a prune
/// keeps for it.
#[derive(Clone, Debug, Serialize)]
pub struct Held {
    pub connection: ConnectionId,
    pub consumer: String,
    /// The output's name, or [`TAP`].
    pub output: String,
    /// How many messages older than the margin it has not acknowledged.
    pub messages: u64,
    /// When the oldest of them was published.
    pub oldest: Timestamp,
}

/// The bus file, its write-ahead file included, before and after a prune.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BusFile {
    /// Its size in bytes before the prune.
    pub before: u64,
    /// Its size in bytes after the prune.
    pub after: u64,
    /// Whether the prune rewrote it. A dry run, or a run that leaves no free room in the file,
    /// does not.
    pub rewritten: bool,
    /// Why the rewrite, or the emptying of the write-ahead file after it, failed, such as when
    /// other programs held the file past the wait. The deletions stand.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
}

impl Bus {
    /// Deletes each message published more than `older_than` ago, by the clock of the bus's
    /// machine, that every connection reading it has acknowledged, taps and disabled ones
    /// included, unless it is a request with no reply whose deadline is still ahead. A request
    /// goes with its reply. Then it rewrites the file, so that the space goes back to the disk.
    ///
    /// It deletes in short writes with a pause between them, so that other programs keep
    /// writing. The rewrite holds the file's write lock while it runs: other writers wait, 0.5
    /// to 1.6 s per 160 MB the file keeps, and fail past 5 s. A rewrite that fails leaves the
    /// deletions, and says why in [`BusFile::failure`].
    ///
    /// A deleted message is gone: [`Bus::message`] no longer finds it, and its id, published
    /// again, makes a new message. An ack at or below a connection's cursor changes nothing,
    /// deleted message or not. A prune never frees a seq to be given again.
    pub fn prune(&self, older_than: Duration) -> Result<Pruned> {
        self.prune_as(older_than, false)
    }

    /// What [`Bus::prune`] would delete, and what holds messages back, deleting nothing.
    pub fn prune_dry_run(&self, older_than: Duration) -> Result<Pruned> {
        self.prune_as(older_than, true)
    }

    fn prune_as(&self, older_than: Duration, dry_run: bool) -> Result<Pruned> {
        let cutoff = Timestamp::now()
            .checked_sub(older_than)
            .unwrap_or(Timestamp::MIN);
        let before = self.file_size()?;
        let young = self.read(|tx| first_published_since(tx, cutoff))?;
        let mut deleted = 0;
        let mut after = Seq(0);
        loop {
            let batch = if dry_run {
                self.read(|tx| batch(tx, after, young, false))?
            } else {
                self.write(|tx| batch(tx, after, young, true))?
            };
            deleted += batch.deletable;
            let Some(last) = batch.last_looked_at else {
                break;
            };
            after = last;
            if !dry_run {
                std::thread::sleep(PAUSE);
            }
        }
        let held = self.read(|tx| held(tx, young))?;
        let (rewritten, failure) = if dry_run {
            (false, None)
        } else {
            self.rewrite()
        };
        Ok(Pruned {
            dry_run,
            deleted,
            held,
            file: BusFile {
                before,
                after: self.file_size()?,
                rewritten,
                failure,
            },
        })
    }

    fn rewrite(&self) -> (bool, Option<String>) {
        let free = self
            .sql
            .pragma_query_value(None, "freelist_count", |row| row.get::<_, i64>(0));
        let rewritten = match free {
            Ok(free) if free > 0 => match self.sql.execute_batch("VACUUM") {
                Ok(()) => true,
                Err(error) => return (false, Some(error.to_string())),
            },
            Ok(_) => false,
            Err(error) => return (false, Some(error.to_string())),
        };
        let failure = match self.empty_wal(rewritten) {
            Ok(true) => None,
            Ok(false) => Some(
                "readers kept the write-ahead file from being emptied: the next prune empties it"
                    .to_owned(),
            ),
            Err(error) => Some(error.to_string()),
        };
        (rewritten, failure)
    }

    fn empty_wal(&self, rewritten: bool) -> Result<bool> {
        if !rewritten && self.files()?[1] == 0 {
            return Ok(true);
        }
        // SQLite: VACUUM writes the whole new file through the write-ahead file. A passive
        // checkpoint copies it back without stopping writers. A truncating one then empties
        // it, holding the write lock while it waits for every reader to finish.
        self.sql
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        self.sql.busy_timeout(EMPTYING_WAIT)?;
        let busy = self
            .sql
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                row.get::<_, i64>(0)
            });
        self.sql.busy_handler(Some(wait_for_lock))?;
        Ok(busy? == 0)
    }

    fn file_size(&self) -> Result<u64> {
        Ok(self.files()?.iter().sum())
    }

    fn files(&self) -> Result<[u64; 2]> {
        let Some(path) = self.sql.path().filter(|path| !path.is_empty()) else {
            return Ok([0, 0]);
        };
        let wal = format!("{path}-wal");
        let size = |file: &Path| match std::fs::metadata(file) {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(source) => Err(Error::Io {
                path: file.to_owned(),
                source,
            }),
        };
        Ok([size(Path::new(path))?, size(Path::new(&wal))?])
    }
}

fn first_published_since(tx: &Transaction, cutoff: Timestamp) -> Result<Seq> {
    let mut statement = tx.prepare("SELECT seq, published FROM messages ORDER BY seq")?;
    let mut rows = statement.query([])?;
    let mut last = 0;
    while let Some(row) = rows.next()? {
        last = row.get(0)?;
        let published: Timestamp = parsed(row, 1)?;
        if published >= cutoff {
            return Ok(Seq(last));
        }
    }
    Ok(Seq(last + 1))
}

struct Batch {
    deletable: u64,
    last_looked_at: Option<Seq>,
}

fn batch(tx: &Transaction, after: Seq, young: Seq, delete: bool) -> Result<Batch> {
    let tap: Option<i64> = tx.query_row(
        "SELECT min(cursor) FROM connections WHERE output = ?1",
        [TAP],
        |row| row.get(0),
    )?;
    let cursors = tx
        .prepare("SELECT output, min(cursor) FROM connections WHERE output != ?1 GROUP BY output")?
        .query_map([TAP], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<HashMap<String, i64>>>()?;
    let last_readable = tap.unwrap_or(i64::MAX).min(young.0 - 1);
    let now = Timestamp::now();
    let mut deletable = 0;
    let mut last = None;
    let mut candidates = tx.prepare(
        "SELECT m.seq, m.output, r.deadline, r.replied IS NOT NULL
         FROM messages m LEFT JOIN requests r ON r.seq = m.seq
         WHERE m.seq > ?1 AND m.seq <= ?2 ORDER BY m.seq LIMIT ?3",
    )?;
    let mut rows = candidates.query(params![after.0, last_readable, BATCH])?;
    let mut drop_request = tx.prepare("DELETE FROM requests WHERE seq = ?1")?;
    let mut drop_message = tx.prepare("DELETE FROM messages WHERE seq = ?1")?;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        let output: String = row.get(1)?;
        let deadline: Option<Timestamp> = parsed_or_null(row, 2)?;
        let replied: bool = row.get(3)?;
        last = Some(Seq(seq));
        let unread = cursors.get(&output).is_some_and(|cursor| seq > *cursor);
        let waiting = deadline.is_some_and(|deadline| deadline > now) && !replied;
        if unread || waiting {
            continue;
        }
        deletable += 1;
        if delete {
            drop_request.execute([seq])?;
            drop_message.execute([seq])?;
        }
    }
    Ok(Batch {
        deletable,
        last_looked_at: last,
    })
}

fn held(tx: &Transaction, young: Seq) -> Result<Vec<Held>> {
    let connections = tx
        .prepare("SELECT id, consumer, output, cursor FROM connections ORDER BY id")?
        .query_map([], |row| {
            Ok((
                ConnectionId(row.get(0)?),
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut tap =
        tx.prepare("SELECT count(*), min(seq) FROM messages WHERE seq > ?1 AND seq < ?2")?;
    let mut one = tx.prepare(
        "SELECT count(*), min(seq) FROM messages WHERE output = ?3 AND seq > ?1 AND seq < ?2",
    )?;
    let mut held = Vec::new();
    for (connection, consumer, output, cursor) in connections {
        let (count, oldest): (i64, Option<i64>) = if output == TAP {
            tap.query_row(params![cursor, young.0], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
        } else {
            one.query_row(params![cursor, young.0, output], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
        };
        let Some(oldest) = oldest else { continue };
        let oldest = tx.query_row(
            "SELECT published FROM messages WHERE seq = ?1",
            [oldest],
            |row| parsed(row, 0),
        )?;
        held.push(Held {
            connection,
            consumer,
            output,
            messages: u64::try_from(count).unwrap_or_default(),
            oldest,
        });
    }
    Ok(held)
}
