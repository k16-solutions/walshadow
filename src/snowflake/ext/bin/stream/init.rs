use std::num::NonZeroUsize;

use anyhow::Result;
use walshadow::init::InitOpts;
use walshadow::snowflake::config::DestinationKind;

use crate::args::InitArgs;

pub(crate) fn dispatch(args: InitArgs) -> Result<Option<InitOpts>> {
    let destination = args.destination;
    let opts = args.into_opts();
    if destination == DestinationKind::ClickHouse {
        return Ok(Some(opts));
    }
    crate::runtime(NonZeroUsize::new(1))?.block_on(walshadow::init::run_for(opts, destination))?;
    Ok(None)
}
