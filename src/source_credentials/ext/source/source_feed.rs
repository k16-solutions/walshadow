use super::*;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

pub(super) struct Connection {
    stream: ReplicationConn,
    role: Option<Arc<str>>,
}

pub(super) async fn connect(cfg: &PgConfig) -> Result<Connection> {
    let login = crate::source_credentials::resolve(cfg).await?;
    let stream = crate::source_credentials::connect_as(cfg, &login).await?;
    Ok(Connection {
        stream,
        role: Some(login.user.as_str().into()),
    })
}

impl Deref for Connection {
    type Target = ReplicationConn;

    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stream
    }
}

impl SourceFeed {
    pub fn take_replication_role(&mut self) -> Option<Arc<str>> {
        self.conn.role.take()
    }
}
