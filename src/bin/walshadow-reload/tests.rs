use super::*;
use std::os::unix::fs::symlink;
use tokio::net::UnixListener;
use tokio::time::sleep;

#[tokio::test(start_paused = true)]
async fn debounces_rotations_retries_io_and_waits_for_a_new_version_after_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let args = Args::parse_from(["walshadow-reload", "--mount", dir.path().to_str().unwrap()]);
    let args = Args {
        socket: dir.path().join("control.sock"),
        ..args
    };
    let stats = Stats::default();
    let projection = args.mount.join("..data");
    assert!(watch(&args, &stats).await.is_err());
    let rotate = |name| {
        let tmp = args.mount.join("..new");
        symlink(name, &tmp).unwrap();
        std::fs::rename(tmp, &projection).unwrap();
    };
    rotate("v1");
    let test = async {
        sleep(Duration::from_millis(1500)).await;
        rotate("v2");
        sleep(Duration::from_secs(2)).await;
        assert_eq!(stats.attempts.get(), 0);
        sleep(Duration::from_secs(1)).await;
        assert_eq!(stats.failures.get(), 1);
        let listener = UnixListener::bind(&args.socket).unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = String::new();
        stream.read_to_string(&mut request).await.unwrap();
        assert_eq!(request, "reload\n");
        stream.write_all(b"OK pending\n").await.unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(stats.last_success.get(), 0);
        assert_eq!(stats.attempts.get(), 1);
        assert_eq!(stats.failures.get(), 1);
        assert!(!stats.success.get());
        stream.write_all(b"ERR rejected\n").await.unwrap();
        sleep(Duration::from_secs(30)).await;
        assert_eq!(stats.attempts.get(), 2);
        assert_eq!(stats.failures.get(), 2);
        assert!(!stats.success.get());
        rotate("v3");
        let (_hung, _) = listener.accept().await.unwrap();
        sleep(Duration::from_secs(16)).await;
        assert_eq!(stats.failures.get(), 3);
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(b"OK note\n").await.unwrap();
        sleep(Duration::from_secs(5)).await;
        assert_eq!(stats.attempts.get(), 4);
        assert_eq!(stats.failures.get(), 3);
        assert!(stats.success.get());
        assert!(stats.last_success.get() > 0);
        let last = stats.last_success.get();
        rotate("v4");
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(b"OK pending\n").await.unwrap();
        let (_retry, _) = listener.accept().await.unwrap();
        assert!(stats.success.get());
        assert_eq!(stats.last_success.get(), last);
        assert_eq!(stats.attempts.get(), 4);
        assert_eq!(stats.failures.get(), 3);
    };
    tokio::select! {
        result = watch(&args, &stats) => panic!("{result:?}"),
        _ = test => {}
        _ = sleep(Duration::from_secs(120)) => panic!("reload timed out"),
    }
}
