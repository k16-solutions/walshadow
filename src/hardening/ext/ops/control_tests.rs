#[tokio::test]
async fn malformed_tenant_request_omits_config_from_socket_error() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("control.sock");
    let _server = serve(sock.clone(), ctx_at(dir.path())).unwrap();
    let mut stream = UnixStream::connect(sock).await.unwrap();
    stream
        .write_all(b"tenant-put\n[tenant.acme.ch]\npassword = 'db-canary")
        .await
        .unwrap();
    stream.shutdown().await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("ERR "));
    assert!(!response.contains("canary"));
    assert!(response.contains("line 2, column"));
}

#[tokio::test]
async fn malformed_fragment_omits_config_from_socket_error() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("control.sock");
    let ctx = ctx_at(dir.path());
    let frag = ctx.fragment.path();
    std::fs::create_dir_all(frag.parent().unwrap()).unwrap();
    std::fs::write(&frag, "[ch]\npassword = 'db-canary").unwrap();
    let _server = serve(sock.clone(), ctx).unwrap();
    let response = call(&sock, "unset", "[ch]\nport = \"\"").await;
    assert!(response.starts_with("ERR parse"));
    assert!(!response.contains("canary"));
    assert!(response.contains("line 2, column"), "{response}");
}

#[tokio::test]
async fn a_missing_verb_never_echoes_the_first_body_token() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("control.sock");
    let _server = serve(sock.clone(), ctx_at(dir.path())).unwrap();
    let response = call(&sock, "password='db-canary'", "").await;
    assert_eq!(response, "ERR unknown command\n");
}

#[tokio::test]
async fn typed_password_errors_report_the_key_without_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("control.sock");
    let _server = serve(sock.clone(), ctx_at(dir.path())).unwrap();
    let response = call(&sock, "apply", "[ch]\npassword = 12345678").await;
    assert!(response.starts_with("ERR "));
    assert!(response.contains("ch.password"), "{response}");
    assert!(!response.contains("12345678"));
}
