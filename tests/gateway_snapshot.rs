use flare_im_server_runtime::gateway::snapshot::{Snapshot, Versioned};
use http::StatusCode;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn revocation_material_fails_closed_until_ready_and_after_last_confirmation_expires() {
    let (snapshot, watch) = Snapshot::channel();
    let missing = snapshot.require_fresh().err().unwrap();
    assert_eq!(missing.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(missing.reason, "AUTH_MATERIAL_NOT_READY");
    assert!(watch.publish(Versioned {
        version: 5,
        value: "revocations"
    }));
    for _ in 0..4 {
        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(watch.confirm(5));
    }
    assert_eq!(snapshot.require_fresh().unwrap().value, "revocations");
    tokio::time::advance(Duration::from_secs(45)).await;
    assert!(!watch.publish(Versioned {
        version: 4,
        value: "old"
    }));
    assert!(!watch.confirm(6));
    tokio::time::advance(Duration::from_secs(16)).await;
    let stale = snapshot.require_fresh().err().unwrap();
    assert_eq!(stale.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(stale.reason, "AUTH_MATERIAL_STALE");
    assert!(watch.confirm(5));
    assert_eq!(snapshot.require_fresh().unwrap().version, 5);
}
