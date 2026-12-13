//! Single-state lookups (room type, encryption, any `get_state`) on a warm
//! process: the immutable field id and `event_sn -> event_id` mapping come from
//! memory, and the list filters' room type needs no statement at all.
use salvo::prelude::*;
use salvo::test::{ResponseExt, TestClient};
use serde_json::{Value, json};

use crate::core::directory::RoomTypeFilter;
use crate::core::events::StateEventType;
use crate::core::room::RoomType;
use crate::core::{OwnedDeviceId, OwnedRoomId, OwnedUserId, UnixMillis, UserId};
use crate::test_database::sql_spy::SqlSpy;
use crate::{config, data};

#[test]
#[ignore = "requires an empty dedicated PALPO_TEST_DATABASE_URL; run alone"]
fn review_state_lookups_reuse_immutable_ids() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn provision(localpart: &str) -> (OwnedUserId, String) {
    let user = UserId::parse(format!("@{localpart}:{}", config::server_name())).unwrap();
    data::user::create_user(&data::user::NewDbUser {
        id: user.clone(),
        ty: None,
        is_admin: false,
        is_guest: false,
        is_local: true,
        localpart: localpart.into(),
        server_name: user.server_name().to_owned(),
        appservice_id: None,
        created_at: UnixMillis::now(),
    })
    .await
    .unwrap();
    data::user::ensure_profile_exists(&user).await.unwrap();
    let token = format!("{localpart}-token");
    data::user::device::create_device(&user, &OwnedDeviceId::from("D"), &token, None, None)
        .await
        .unwrap();
    crate::user::get_push_rules(&user).await.unwrap();
    (user, token)
}

async fn create(service: &Service, token: &str, body: Value) -> OwnedRoomId {
    let router = service.router();
    let request = TestClient::post("http://localhost/_matrix/client/v3/createRoom")
        .add_header("Authorization", format!("Bearer {token}"), true)
        .json(&body);
    let mut response = tokio::spawn(async move { request.send(router).await })
        .await
        .unwrap();
    let body: Value = response.take_json().await.unwrap();
    assert_eq!(response.status_code, Some(StatusCode::OK), "{body}");
    body["room_id"].as_str().unwrap().try_into().unwrap()
}

/// Statements other than the pool's constant checkout probe.
fn statements(spy: &SqlSpy) -> Vec<String> {
    let queries = spy
        .snapshot()
        .into_iter()
        .filter(|query| !query.starts_with("SELECT $1 -- binds: [1]"))
        .collect();
    spy.reset();
    queries
}

async fn run() {
    crate::test_database::init();
    config::CONFIG.get_or_init(|| {
        serde_json::from_value(json!({
            "server_name": "state-cache.example",
            "db": {"url": "unused-test-config"},
            "ip_range_denylist": [],
            "auto_join_rooms": [],
        }))
        .unwrap()
    });
    let (_alice, token) = provision("state_cache_alice").await;
    let service = Service::new(crate::routing::root());

    let plain = create(&service, &token, json!({"room_version": "11"})).await;
    let space = create(
        &service,
        &token,
        json!({"room_version": "11", "creation_content": {"type": "m.space"}}),
    )
    .await;
    let encrypted = create(
        &service,
        &token,
        json!({"room_version": "11", "initial_state": [{
            "type": "m.room.encryption", "state_key": "",
            "content": {"algorithm": "m.megolm.v1.aes-sha2"},
        }]}),
    )
    .await;
    let rooms = [&*plain, &*space, &*encrypted];

    // Cold answers come from storage and must match the room state.
    assert_eq!(super::get_room_type(&plain).await.unwrap(), None);
    assert_eq!(
        super::get_room_type(&space).await.unwrap(),
        Some(RoomType::Space)
    );
    assert_eq!(super::get_room_type(&encrypted).await.unwrap(), None);
    assert!(!super::is_encrypted(&plain).await);
    assert!(super::is_encrypted(&encrypted).await);
    for room in rooms {
        super::get_state(room, &StateEventType::RoomCreate, "", None)
            .await
            .unwrap();
    }

    let spy = SqlSpy::install().await;
    spy.reset();

    // The sliding-sync `not_room_types` filter over every room is free when warm.
    let listed = super::filter_rooms(&rooms, &[RoomTypeFilter::Space], true).await;
    assert_eq!(listed, vec![&*plain, &*encrypted]);
    let spaces = super::filter_rooms(&rooms, &[RoomTypeFilter::Space], false).await;
    assert_eq!(spaces, vec![&*space]);
    assert!(super::is_encrypted(&encrypted).await);
    let warm_filters = statements(&spy);
    assert!(
        warm_filters.is_empty(),
        "warm room-type and encryption checks issued {warm_filters:#?}"
    );

    // A warm single-state lookup reads the room's frame and the event itself,
    // never the field dictionary or the event id behind a sequence number.
    for room in rooms {
        let create = super::get_state(room, &StateEventType::RoomCreate, "", None)
            .await
            .unwrap();
        assert_eq!(create.room_id, *room);
    }
    let warm_state = statements(&spy);
    assert!(
        warm_state
            .iter()
            .all(|query| !query.contains("room_state_fields")
                && !query.contains(r#"SELECT "event_points"."event_id" FROM "event_points""#)),
        "warm state lookups resolved immutable ids again: {warm_state:#?}"
    );
    assert!(
        warm_state.len() <= 2 * rooms.len(),
        "warm state lookups issued {} statements for {} rooms: {warm_state:#?}",
        warm_state.len(),
        rooms.len()
    );

    // An unencrypted answer is never cached: enabling encryption shows at once.
    let router = service.router();
    let request = TestClient::put(format!(
        "http://localhost/_matrix/client/v3/rooms/{plain}/state/m.room.encryption/"
    ))
    .add_header("Authorization", format!("Bearer {token}"), true)
    .json(&json!({"algorithm": "m.megolm.v1.aes-sha2"}));
    let response = tokio::spawn(async move { request.send(router).await })
        .await
        .unwrap();
    assert_eq!(response.status_code, Some(StatusCode::OK));
    assert!(super::is_encrypted(&plain).await);

    spy.assert_coverage().await;
    spy.uninstall().await;
}
