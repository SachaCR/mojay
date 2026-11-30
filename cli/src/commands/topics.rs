//! `mojay create-topic`, `mojay delete-topic` and `mojay topics`.

use std::io::{BufRead, Write};
use std::path::Path;
use std::time::Duration;

use mojay::{Db, FsyncPolicy, LogConfig, Retention, TopicConfig};

use super::{CliResult, open_existing};
use crate::parse;

#[derive(Debug, clap::Args)]
pub struct CreateArgs {
    /// Topic name: letters, digits, ".", "_" and "-".
    pub name: String,
    /// Number of partitions, fixed at creation.
    #[arg(long, short, default_value_t = 1)]
    pub partitions: u32,
    /// Maximum segment size, e.g. 64MiB.
    #[arg(long, value_parser = parse::size, default_value = "64MiB")]
    pub segment_size: u64,
    /// fsync policy: always, never, or an interval such as 100ms.
    #[arg(long, value_parser = parse::fsync, default_value = "always")]
    pub fsync: FsyncPolicy,
    /// Largest message accepted, e.g. 4MiB. 1MiB by default, like Kafka.
    #[arg(long, value_parser = parse::size, default_value = "1MiB")]
    pub max_message_size: u64,
    /// Maximum partition size before the oldest segments are deleted, e.g. 10GiB.
    #[arg(long, value_parser = parse::size)]
    pub retention_size: Option<u64>,
    /// Maximum segment age before deletion, e.g. 7d.
    #[arg(long, value_parser = parse::duration)]
    pub retention_time: Option<Duration>,
}

pub fn create(data: &Path, args: CreateArgs, out: &mut impl Write) -> CliResult {
    let db = Db::open(data)?;
    let config = TopicConfig {
        partitions: args.partitions,
        log: LogConfig {
            segment_max_bytes: args.segment_size,
            fsync: args.fsync,
            max_message_bytes: args.max_message_size,
            retention: Retention {
                max_bytes: args.retention_size,
                max_age: args.retention_time,
            },
            ..LogConfig::default()
        },
    };
    db.create_topic(&args.name, config)?;
    writeln!(
        out,
        "topic \"{}\" created ({} partition{})",
        args.name,
        args.partitions,
        if args.partitions > 1 { "s" } else { "" }
    )?;
    Ok(())
}

#[derive(Debug, clap::Args)]
pub struct DeleteArgs {
    /// The topic to delete.
    pub name: String,
    /// Delete without asking for confirmation. Required when no one can
    /// answer (no terminal: scripts, CI).
    #[arg(long, short)]
    pub yes: bool,
}

/// Where the confirmation of a deletion comes from, without `--yes`.
pub enum Confirmation<'a> {
    /// A terminal: ask the question on `prompt`, read the answer from `input`.
    Ask {
        input: &'a mut dyn BufRead,
        prompt: &'a mut dyn Write,
    },
    /// No terminal: no one can answer.
    Unavailable,
}

pub fn delete(
    data: &Path,
    args: DeleteArgs,
    confirmation: Confirmation<'_>,
    out: &mut impl Write,
) -> CliResult {
    let db = open_existing(data)?;
    let name = &args.name;
    // Not worth a question if there is nothing to delete.
    if !db.list_topics()?.contains(name) {
        return Err(mojay::Error::UnknownTopic(name.clone()).into());
    }
    if !args.yes {
        let question =
            format!("Delete topic \"{name}\" and all its messages? This cannot be undone.");
        let confirmed = match confirmation {
            Confirmation::Ask { input, prompt } => confirm(&question, input, prompt)?,
            Confirmation::Unavailable => {
                return Err(format!(
                    "deleting topic \"{name}\" cannot be undone: add --yes to confirm"
                )
                .into());
            }
        };
        if !confirmed {
            writeln!(out, "topic \"{name}\" kept")?;
            return Ok(());
        }
    }
    db.delete_topic(name)?;
    writeln!(out, "topic \"{name}\" deleted")?;
    Ok(())
}

/// Asks a yes/no question, "no" by default: only "y" or "yes" (any case)
/// confirms. An empty line or the end of the input means no.
fn confirm(question: &str, input: &mut dyn BufRead, prompt: &mut dyn Write) -> CliResult<bool> {
    write!(prompt, "{question} [y/N] ")?;
    prompt.flush()?;
    let mut answer = String::new();
    input.read_line(&mut answer)?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

pub fn list(data: &Path, out: &mut impl Write) -> CliResult {
    for name in open_existing(data)?.list_topics()? {
        writeln!(out, "{name}")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::confirm;

    fn answer(input: &str) -> bool {
        let mut prompt = Vec::new();
        let confirmed = confirm("Delete?", &mut input.as_bytes(), &mut prompt).unwrap();
        assert_eq!(String::from_utf8(prompt).unwrap(), "Delete? [y/N] ");
        confirmed
    }

    #[test]
    fn only_yes_confirms() {
        for yes in ["y\n", "Y\n", "yes\n", "YES\n", "  y  \n"] {
            assert!(answer(yes), "{yes:?}");
        }
        for no in ["\n", "", "n\n", "no\n", "yep\n", "oui\n"] {
            assert!(!answer(no), "{no:?}");
        }
    }
}
