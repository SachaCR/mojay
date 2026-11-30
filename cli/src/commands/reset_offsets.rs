//! `mojay reset-offsets`: move a stopped group's committed offsets, like
//! `kafka-consumer-groups --reset-offsets`. A dry run unless `--execute`.

use std::io::Write;
use std::path::Path;

use mojay::{OffsetChange, ResetTo};

use super::{CliResult, open_existing};

#[derive(Debug, clap::Args)]
#[command(group(
    clap::ArgGroup::new("target")
        .required(true)
        .args(["to_earliest", "to_latest", "to_offset"])
))]
pub struct Args {
    /// The consumer group whose offsets to reset. It must be stopped.
    #[arg(long, short)]
    pub group: String,
    /// The topic.
    #[arg(long, short)]
    pub topic: String,
    /// Only this partition (all partitions by default).
    #[arg(long, short)]
    pub partition: Option<u32>,
    /// To the first available offset: read everything still kept again.
    #[arg(long)]
    pub to_earliest: bool,
    /// To the read limit: only read messages written from now on.
    #[arg(long)]
    pub to_latest: bool,
    /// To this offset, in each partition concerned.
    #[arg(long, value_name = "OFFSET")]
    pub to_offset: Option<u64>,
    /// Apply the change. Without it, only shows what would change.
    #[arg(long)]
    pub execute: bool,
}

pub fn run(data: &Path, args: Args, out: &mut impl Write) -> CliResult {
    let db = open_existing(data)?;
    let to = match (args.to_earliest, args.to_latest, args.to_offset) {
        (true, _, _) => ResetTo::Earliest,
        (_, true, _) => ResetTo::Latest,
        (_, _, Some(offset)) => ResetTo::Offset(offset),
        // clap requires exactly one of them (the "target" group).
        _ => {
            return Err("choose --to-earliest, --to-latest or --to-offset"
                .to_string()
                .into());
        }
    };
    let changes = if args.execute {
        db.reset_offsets(&args.group, &args.topic, args.partition, to)?
    } else {
        db.preview_offset_reset(&args.group, &args.topic, args.partition, to)?
    };
    print_changes(&args.group, &args.topic, &changes, out)?;
    if args.execute {
        writeln!(out, "\noffsets reset")?;
    } else {
        writeln!(out, "\ndry run: nothing changed, add --execute to apply")?;
    }
    Ok(())
}

fn print_changes(
    group: &str,
    topic: &str,
    changes: &[OffsetChange],
    out: &mut impl Write,
) -> CliResult {
    writeln!(out, "group  {group}\ntopic  {topic}\n")?;
    writeln!(out, "{:<10} {:>12} {:>12}", "partition", "current", "new")?;
    for change in changes {
        let current = change
            .before
            .map_or_else(|| "-".to_string(), |offset| offset.to_string());
        writeln!(
            out,
            "{:<10} {:>12} {:>12}",
            change.partition, current, change.after
        )?;
    }
    Ok(())
}
