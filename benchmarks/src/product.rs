// The installed program has its own command surface. It shares the actual
// reader/writer modules with bace-bench, but never dispatches research commands.
#![allow(dead_code, reason = "the shared modules also contain research-only paths")]
include!("engine.rs");
mod flow_score;

const HELP: &str = "BACE 0.2.0-rc.1 | Nasdaq ITCH 5.0 historical storage
  bace convert INPUT.itch OUTPUT.bace
  bace inspect FILE.bace
  bace verify FILE.bace [INPUT.itch]
  bace orders FILE.bace TICKER START END [--itch]
  bace screen OLDEST.bace MIDDLE.bace LATEST.bace [TICKER ...]
  bace query FILE.bace TICKER START END
  bace sum-shares [--ranges] FILE.bace
  bace restore FILE.bace OUTPUT.itch
  bace recover FILE.bace OUTPUT.itch
  bace bench FILE.bace

Use uncompressed, two-byte length-prefixed ITCH. Keep the original.
Conversion checks every source byte before publishing a new file.
Orders returns A/F submissions in feed order as JSON lines or original frames.
Screen tests 16 order-flow rules on 09:30–11:00 ET. Defaults to AAPL MSFT AMD KO.
Query returns [sum(price_1e4 * shares), 10000 * sum(shares), orders].
Divide the first number by the second for a dollar price when shares > 0.
Times use HH:MM:SS[.fraction] or nanoseconds from midnight, end excluded.
Range sums check only the selected parts. Verify checks the entire file.
Bench times CRC-checked reconstruction without writing a second file.";

fn run(mut args: Vec<String>) -> Result<(), String> {
    let count = args.len();
    let op = args.get(1).map(String::as_str).unwrap_or("");
    let checked = match (op, count) {
        ("" | "-h" | "--help" | "help", 1 | 2) => {
            println!("{HELP}");
            return Ok(());
        }
        ("--version", 2) => {
            println!("BACE 0.2.0-rc.1");
            return Ok(());
        }
        ("orders", 6 | 7) => return orders::execute(&args),
        ("screen", 5..) => {
            let result = screen(&args[2..5], &args[5..])?;
            println!("{result}");
            return Ok(());
        }
        ("convert", 4) => "v1-archive",
        ("place", 4) => "v1-place", // Earlier scripts can still upgrade a stage-26 file.
        ("query", 6) => {
            let filter = orders::filter(&args[3], &args[4], &args[5])?;
            args[4] = filter.start.to_string();
            args[5] = filter.end.to_string();
            "v1-query"
        }
        ("sum-shares", 3) => "v1-sum-shares",
        ("sum-shares", 4) if args[2] == "--ranges" => {
            args.remove(2);
            "v1-sum-ranges"
        }
        ("inspect" | "bench", 3) | ("verify", 3 | 4) | ("restore" | "recover", 4) => "",
        _ => return Err(HELP.to_owned()),
    };
    let info = if checked.is_empty() {
        container::command(&args)
    } else {
        args[1] = checked.to_string();
        container::checked::execute(&args)
    }.map_err(|e| e.to_string())?;
    println!("{info}");
    Ok(())
}

fn main() {
    std::panic::set_hook(Box::new(|_| {}));
    let r = std::panic::catch_unwind(|| {
        let args = std::env::args_os()
            .map(|a| a.into_string().map_err(|_| "arguments must be valid UTF-8"))
            .collect::<Result<Vec<_>, _>>()?;
        run(args)
    }).unwrap_or_else(|_| Err("invalid data or interrupted output".into()));
    if let Err(msg) = r {
        eprintln!("BACE failed: {msg}");
        std::process::exit(1);
    }
}

// Use the supplied session order. ITCH time-of-day values cannot tell us
// whether the caller chose chronological dates or complete opening windows.
fn screen(paths: &[String], tickers: &[String]) -> Result<serde_json::Value, String> {
    use std::os::unix::fs::MetadataExt;
    let defaults = ["AAPL", "MSFT", "AMD", "KO"].map(String::from);
    let names = if tickers.is_empty() { &defaults[..] } else { tickers };
    let mut symbols = Vec::new();
    let mut unique = std::collections::HashSet::new();
    for name in names {
        let key = orders::filter(name, "09:30:00", "11:00:00")?.symbol;
        if name.trim() != name || !unique.insert(key) {
            return Err("supply unique tickers without surrounding spaces".into());
        }
        symbols.push(key);
    }
    let mut files = std::collections::HashSet::new();
    let mut panels = Vec::new();
    let mut seconds = Vec::new();
    for path in paths {
        let start = Instant::now();
        let file = File::open(path).map_err(|e| e.to_string())?;
        let meta = file.metadata().map_err(|e| e.to_string())?;
        if !files.insert((meta.dev(), meta.ino())) {
            return Err("supply three distinct archives in chronological order".into());
        }
        let bins = container::checked::order_blocks::flow_session::collect(&file, &symbols)
            .map_err(|e| format!("session {}: {e}", panels.len() + 1))?;
        for (ticker, series) in names.iter().zip(&bins) {
            if series.iter().all(|x| x[0] == 0 && x[1] == 0) {
                return Err(format!("no morning submissions for {ticker} in session {}", panels.len() + 1));
            }
        }
        panels.push(bins);
        seconds.push(start.elapsed().as_secs_f64());
    }
    let start = Instant::now();
    let mut result = flow_score::evaluate(&panels)?;
    result["evaluation_seconds"] = json!(start.elapsed().as_secs_f64());
    result["collect_seconds"] = json!(seconds);
    result["symbols"] = json!(names);
    result["panels"] = json!(panels);
    Ok(result)
}
