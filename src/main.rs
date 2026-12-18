use arrow_array::{Array, Int64Array};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

type Row = (i64, u64, i128);
const BUFFER: usize = 8192;
const LINE_LIMIT: usize = 64;

#[derive(Default)]
struct Stats {
    scanned: u64,
    selected: u64,
    groups: u64,
    runs: u64,
    merges: u64,
    read_bytes: u64,
    written_bytes: u64,
}

struct Workspace(PathBuf);
impl Workspace {
    fn new(base: &Path) -> io::Result<Self> {
        for attempt in 0..1024 {
            let path = base.join(format!("spillway-{}-{attempt}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "spill workspace unavailable",
        ))
    }
}
impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn emit(w: &mut impl Write, (key, count, sum): Row, stats: &mut Stats) -> io::Result<()> {
    w.write_all(&key.to_le_bytes())?;
    w.write_all(&count.to_le_bytes())?;
    w.write_all(&sum.to_le_bytes())?;
    stats.written_bytes += 32;
    Ok(())
}

fn read(r: &mut impl Read, stats: &mut Stats) -> io::Result<Option<Row>> {
    let mut b = [0; 32];
    if r.read(&mut b[..1])? == 0 {
        return Ok(None);
    }
    r.read_exact(&mut b[1..])?;
    stats.read_bytes += 32;
    Ok(Some((
        i64::from_le_bytes(b[..8].try_into().unwrap()),
        u64::from_le_bytes(b[8..16].try_into().unwrap()),
        i128::from_le_bytes(b[16..].try_into().unwrap()),
    )))
}

fn grouped(rows: &[(i64, i64)]) -> impl Iterator<Item = Row> + '_ {
    let mut i = 0;
    std::iter::from_fn(move || {
        let &(key, _) = rows.get(i)?;
        let mut count = 0;
        let mut sum = 0;
        while i < rows.len() && rows[i].0 == key {
            count += 1;
            sum += i128::from(rows[i].1);
            i += 1;
        }
        Some((key, count, sum))
    })
}

fn writer(path: &Path) -> io::Result<BufWriter<File>> {
    Ok(BufWriter::with_capacity(BUFFER, File::create(path)?))
}
fn reader(path: &Path) -> io::Result<BufReader<File>> {
    Ok(BufReader::with_capacity(BUFFER, File::open(path)?))
}

struct Engine<'a> {
    workspace: &'a Workspace,
    levels: Vec<Option<u64>>,
    sequence: u64,
    stats: Stats,
}
impl Engine<'_> {
    fn path(&self, id: u64) -> PathBuf {
        self.workspace.0.join(format!("{id}.run"))
    }
    fn next_id(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }
    fn merge(&mut self, a: u64, b: u64) -> io::Result<u64> {
        let out_id = self.next_id();
        let mut r = reader(&self.path(a))?;
        let mut s = reader(&self.path(b))?;
        let mut out = writer(&self.path(out_id))?;
        let mut x = read(&mut r, &mut self.stats)?;
        let mut y = read(&mut s, &mut self.stats)?;
        while x.is_some() || y.is_some() {
            let row = match (x, y) {
                (Some((k, n, v)), Some((l, m, w))) if k == l => {
                    x = read(&mut r, &mut self.stats)?;
                    y = read(&mut s, &mut self.stats)?;
                    (
                        k,
                        n.checked_add(m).ok_or_else(|| invalid("count overflow"))?,
                        v.checked_add(w).ok_or_else(|| invalid("sum overflow"))?,
                    )
                }
                (Some(left), Some(right)) if left.0 > right.0 => {
                    y = read(&mut s, &mut self.stats)?;
                    right
                }
                (Some(left), _) => {
                    x = read(&mut r, &mut self.stats)?;
                    left
                }
                (None, Some(right)) => {
                    y = read(&mut s, &mut self.stats)?;
                    right
                }
                _ => unreachable!(),
            };
            emit(&mut out, row, &mut self.stats)?;
        }
        out.flush()?;
        drop((r, s, out));
        fs::remove_file(self.path(a))?;
        fs::remove_file(self.path(b))?;
        self.stats.merges += 1;
        Ok(out_id)
    }
    fn spill(&mut self, rows: &mut Vec<(i64, i64)>) -> io::Result<()> {
        rows.sort_unstable_by_key(|r| r.0);
        let mut id = self.next_id();
        let mut out = writer(&self.path(id))?;
        for entry in grouped(rows) {
            emit(&mut out, entry, &mut self.stats)?;
        }
        out.flush()?;
        drop(out);
        rows.clear();
        self.stats.runs += 1;
        let mut level = 0;
        loop {
            if level == self.levels.len() {
                self.levels.push(Some(id));
                break;
            }
            if let Some(other) = self.levels[level].take() {
                id = self.merge(other, id)?;
                level += 1;
            } else {
                self.levels[level] = Some(id);
                break;
            }
        }
        Ok(())
    }
}

fn output(w: &mut impl Write, (key, count, sum): Row, stats: &mut Stats) -> io::Result<()> {
    writeln!(w, "{key},{count},{sum}")?;
    stats.groups += 1;
    Ok(())
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] {
        println!("usage: spillway BUDGET_BYTES MIN_AMOUNT_CENTS INPUT.parquet|- [SPILL_PARENT]\nUse - for stdin: group_id,amount_cents (headerless)\nstdout: group_id,row_count,total_cents");
        return Ok(());
    }
    if !(3..=4).contains(&args.len()) {
        return Err(
            "usage: spillway BUDGET_BYTES MIN_AMOUNT_CENTS INPUT.parquet|- [SPILL_PARENT]".into(),
        );
    }
    let bytes: usize = args[0].parse()?;
    let min: i64 = args[1].parse()?;
    let capacity = bytes / std::mem::size_of::<(i64, i64)>();
    if capacity == 0 {
        return Err("row buffer budget must be at least 16 bytes".into());
    }
    let mut rows = Vec::new();
    rows.try_reserve_exact(capacity)?;
    let base = args
        .get(3)
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let workspace = Workspace::new(&base)?;
    let mut engine = Engine {
        workspace: &workspace,
        levels: Vec::new(),
        sequence: 0,
        stats: Stats::default(),
    };

    let mut accept = |key: i64, value: i64| -> io::Result<()> {
        engine.stats.scanned += 1;
        if value >= min {
            if rows.len() == capacity {
                engine.spill(&mut rows)?;
            }
            rows.push((key, value));
            engine.stats.selected += 1;
        }
        Ok(())
    };
    if args[2] == "-" {
        let stdin = io::stdin();
        let mut input = stdin.lock();
        let mut line = Vec::with_capacity(LINE_LIMIT);
        loop {
            line.clear();
            if (&mut input)
                .take(LINE_LIMIT as u64)
                .read_until(b'\n', &mut line)?
                == 0
            {
                break;
            }
            if line.len() == LINE_LIMIT && !line.ends_with(b"\n") {
                return Err(invalid("input record exceeds limit").into());
            }
            let text = std::str::from_utf8(&line)?.trim_end_matches(&['\r', '\n'][..]);
            let (key, value) = text
                .split_once(',')
                .ok_or_else(|| invalid("expected group_id,amount_cents"))?;
            let key: i64 = key.parse()?;
            let value: i64 = value.parse()?;
            accept(key, value)?;
        }
    } else {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&args[2])?)?;
        let schema = builder.schema();
        let fields = [
            schema.index_of("group_id")?,
            schema.index_of("amount_cents")?,
        ];
        let mask = ProjectionMask::roots(builder.parquet_schema(), fields);
        for batch in builder
            .with_projection(mask)
            .with_batch_size(4096)
            .build()?
        {
            let batch = batch?;
            let column = |name| -> Result<&Int64Array, io::Error> {
                let index = batch
                    .schema()
                    .index_of(name)
                    .map_err(|_| invalid("missing required column"))?;
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| invalid("group_id and amount_cents must be signed BIGINT"))
            };
            let keys = column("group_id")?;
            let values = column("amount_cents")?;
            for i in 0..batch.num_rows() {
                if keys.is_null(i) || values.is_null(i) {
                    return Err(invalid("NULL group_id or amount_cents").into());
                }
                accept(keys.value(i), values.value(i))?;
            }
        }
    }

    let stdout = io::stdout();
    let mut out = BufWriter::with_capacity(BUFFER, stdout.lock());
    writeln!(out, "group_id,row_count,total_cents")?;
    if engine.stats.runs == 0 {
        rows.sort_unstable_by_key(|r| r.0);
        for row in grouped(&rows) {
            output(&mut out, row, &mut engine.stats)?;
        }
    } else {
        engine.spill(&mut rows)?;
        drop(rows);
        let levels = std::mem::take(&mut engine.levels);
        let mut merged = None;
        for id in levels.into_iter().flatten() {
            merged = Some(match merged {
                Some(other) => engine.merge(other, id)?,
                None => id,
            });
        }
        let mut final_run = reader(&engine.path(merged.unwrap()))?;
        while let Some(row) = read(&mut final_run, &mut engine.stats)? {
            output(&mut out, row, &mut engine.stats)?;
        }
    }
    out.flush()?;
    let s = &engine.stats;
    eprintln!(
        "{{\"scanned\":{},\"selected\":{},\"groups\":{},\"runs\":{},\"merges\":{},\"spill_bytes_read\":{},\"spill_bytes_written\":{},\"row_buffer_budget_bytes\":{bytes}}}",
        s.scanned, s.selected, s.groups, s.runs, s.merges, s.read_bytes, s.written_bytes
    );
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("spillway: {e}");
        std::process::exit(1);
    }
}
