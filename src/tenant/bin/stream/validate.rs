use std::num::NonZeroUsize;

use anyhow::Result;
use clap::Parser;

pub(crate) fn dispatch(argv: &[String]) -> Option<Result<()>> {
    if argv.get(1).map(String::as_str) != Some("validate") {
        return None;
    }
    let rest = std::iter::once(format!("{} validate", argv[0])).chain(argv.iter().skip(2).cloned());
    let cli = walshadow::tenant::validate::Cli::parse_from(rest);
    let rt = match crate::runtime(NonZeroUsize::new(1)) {
        Ok(rt) => rt,
        Err(e) => return Some(Err(e.into())),
    };
    if !rt.block_on(walshadow::tenant::validate::run(
        &cli.config,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )) {
        std::process::exit(1);
    }
    Some(Ok(()))
}
