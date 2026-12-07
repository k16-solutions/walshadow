use std::num::NonZeroUsize;

use anyhow::Result;
use clap::Parser;

pub(crate) fn dispatch(argv: &[String]) -> Option<Result<()>> {
    if argv.get(1).map(String::as_str) != Some("validate") {
        return None;
    }
    Some(run(argv))
}

fn run(argv: &[String]) -> Result<()> {
    let rest = std::iter::once(format!("{} validate", argv[0])).chain(argv.iter().skip(2).cloned());
    let cli = walshadow::tenant::validate::Cli::parse_from(rest);
    let ok = crate::runtime(NonZeroUsize::new(1))?.block_on(walshadow::tenant::validate::run(
        &cli.config,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    ));
    if !ok {
        std::process::exit(1);
    }
    Ok(())
}
