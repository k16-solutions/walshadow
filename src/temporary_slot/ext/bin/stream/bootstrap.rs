use super::*;

pub(crate) async fn during<T>(
    expected: Option<SystemIdentity>,
    mut identify: impl AsyncFnMut() -> Result<SystemIdentity>,
    work: impl Future<Output = T>,
) -> Result<T> {
    let Some(expected) = expected else {
        return Ok(work.await);
    };
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            done = &mut work => return Ok(done),
            () = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
        let now = tokio::time::timeout(Duration::from_secs(10), identify())
            .await
            .context("temporary slot heartbeat timed out")?
            .context("temporary slot connection lost during bootstrap")?;
        same_source(&expected, &now)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPENED: SystemIdentity = SystemIdentity {
        system_id: 1,
        timeline: 2,
        xlogpos: 3,
    };

    #[tokio::test(start_paused = true)]
    async fn beats_each_minute_and_finishes_the_last_query_before_streaming() {
        let mut count = 0;
        during(
            Some(OPENED),
            async || {
                tokio::time::sleep(Duration::from_secs(2)).await;
                count += 1;
                Ok(SystemIdentity {
                    xlogpos: 4,
                    ..OPENED
                })
            },
            tokio::time::sleep(Duration::from_secs(123)),
        )
        .await
        .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_or_moved_slot_aborts_the_wait() {
        let err = during(
            Some(OPENED),
            async || std::future::pending().await,
            std::future::pending::<()>(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("timed out"));
        let err = during(
            Some(OPENED),
            async || {
                Ok(SystemIdentity {
                    timeline: 3,
                    ..OPENED
                })
            },
            std::future::pending::<()>(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("identity moved"));
    }
}
