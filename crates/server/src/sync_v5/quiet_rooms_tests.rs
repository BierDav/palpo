//! Sliding Sync batches idle-room membership reads and still delivers room changes.
use salvo::prelude::*;
use salvo::test::{RequestBuilder, ResponseExt, TestClient};
use serde_json::{Value, json};

use super::*;
use crate::test_database::sql_spy::SqlSpy;

const TOKEN: &str = "sync-quiet-rooms-token";
const ROOMS: usize = 12;

async fn response(builder: RequestBuilder, service: &Service) -> (StatusCode, Value) {
    let router = service.router();
    let mut response = tokio::spawn(async move { builder.send(router).await })
        .await
        .unwrap();
    let status = response.status_code.unwrap();
    (status, response.take_json().await.unwrap_or(Value::Null))
}

fn authed(builder: RequestBuilder) -> RequestBuilder {
    builder.add_header("Authorization", format!("Bearer {TOKEN}"), true)
}

fn body(required_state: Value) -> Value {
    json!({
        "conn_id": "quiet",
        "lists": {"all": {
            "ranges": [[0, 20]],
            "timeline_limit": 1,
            "required_state": required_state,
        }},
        "extensions": {
            "account_data": {"enabled": true},
            "receipts": {"enabled": true},
        },
    })
}

async fn sync(service: &Service, body: &Value, pos: Option<&str>) -> Value {
    let url = format!(
        "http://localhost/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0{}",
        pos.map(|pos| format!("&pos={pos}")).unwrap_or_default()
    );
    let (status, body) = response(authed(TestClient::post(url)).json(body), service).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

fn rooms_in(body: &Value) -> BTreeSet<String> {
    body.get("rooms")
        .and_then(Value::as_object)
        .map(|rooms| rooms.keys().cloned().collect())
        .unwrap_or_default()
}

fn init() {
    crate::test_database::init();
    crate::config::CONFIG.set(serde_json::from_value(json!({
        "server_name":"sync-quiet.test", "db":{"url":"unused-test-config"},
        "ip_range_denylist":[], "presence":{"allow_local":false,"allow_incoming":false,"allow_outgoing":false}
    })).unwrap()).unwrap();
}

#[test]
#[ignore = "requires an empty dedicated PALPO_TEST_DATABASE_URL; run alone"]
fn review_sliding_sync_batches_idle_room_memberships() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(quiet_rooms());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn quiet_rooms() {
    init();
    let user: OwnedUserId = "@owner:sync-quiet.test".try_into().unwrap();
    let device: OwnedDeviceId = "D".into();
    data::user::create_user(&data::user::NewDbUser {
        id: user.clone(),
        ty: None,
        is_admin: false,
        is_guest: false,
        is_local: true,
        localpart: "owner".into(),
        server_name: user.server_name().to_owned(),
        appservice_id: None,
        created_at: UnixMillis::now(),
    })
    .await
    .unwrap();
    data::user::ensure_profile_exists(&user).await.unwrap();
    data::user::device::create_device(&user, &device, TOKEN, None, None)
        .await
        .unwrap();
    let service = Service::new(crate::routing::root());
    let mut rooms = Vec::new();
    for _ in 0..ROOMS {
        let (status, created) = response(
            authed(TestClient::post(
                "http://localhost/_matrix/client/v3/createRoom",
            ))
            .json(&json!({"room_version":"11","preset":"private_chat"})),
            &service,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        rooms.push(created["room_id"].as_str().unwrap().to_owned());
    }

    let request = body(json!([["m.room.create", ""], ["m.room.member", "$ME"]]));
    let spy = SqlSpy::install().await;
    // Returns the response and how many rooms it examined one by one.
    let step = async |request: &Value, pos: &mut Option<String>| -> (Value, usize) {
        spy.reset();
        let body = sync(&service, request, pos.as_deref()).await;
        let statements = spy.snapshot();
        let examined = statements
            .iter()
            .filter(|sql| sql.contains(r#"ORDER BY "room_users"."id" DESC"#))
            .count();
        *pos = body["pos"].as_str().map(str::to_owned);
        (body, examined)
    };
    let send = async |room: &str, txn: &str| -> Value {
        let (status, sent) = response(
            authed(TestClient::put(format!(
                "http://localhost/_matrix/client/v3/rooms/{room}/send/m.room.message/{txn}"
            )))
            .json(&json!({"msgtype":"m.text","body":"ping"})),
            &service,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{sent}");
        sent
    };
    let named = |indices: &[usize]| -> BTreeSet<String> {
        indices.iter().map(|i| rooms[*i].clone()).collect()
    };

    let mut pos = None;
    let (initial, _) = step(&request, &mut pos).await;
    assert_eq!(rooms_in(&initial).len(), ROOMS, "{initial}");
    // The connection records the initial request's position, zero, for every listed
    // room, so the first window with any activity sends every room once more.
    send(&rooms[0], "warm").await;
    let (warm, _) = step(&request, &mut pos).await;
    assert_eq!(rooms_in(&warm).len(), ROOMS, "{warm}");
    let (settled, _) = step(&request, &mut pos).await;
    assert!(rooms_in(&settled).is_empty(), "{settled}");

    // A message brings back its room; the other rooms are ruled out together.
    let sent = send(&rooms[3], "quiet-1").await;
    let (message, examined) = step(&request, &mut pos).await;
    let returned = rooms_in(&message);
    assert!(returned.contains(&rooms[3]), "{message}");
    assert!(returned.is_subset(&named(&[0, 3])), "{message}");
    assert_eq!(
        message["rooms"][&rooms[3]]["timeline"][0]["event_id"],
        sent["event_id"]
    );
    assert!(
        examined <= 2,
        "only rooms with activity may be examined one by one, got {examined}"
    );

    // Room account data and receipts arrive without a timeline event.
    let (status, tagged) = response(
        authed(TestClient::put(format!(
            "http://localhost/_matrix/client/v3/user/{user}/rooms/{}/tags/u.quiet",
            rooms[5]
        )))
        .json(&json!({"order":0.5})),
        &service,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tagged}");
    let (tag, _) = step(&request, &mut pos).await;
    assert!(
        tag["extensions"]["account_data"]["rooms"]
            .get(&rooms[5])
            .is_some(),
        "{tag}"
    );
    let (status, read) = response(
        authed(TestClient::post(format!(
            "http://localhost/_matrix/client/v3/rooms/{}/receipt/m.read/{}",
            rooms[3],
            sent["event_id"].as_str().unwrap()
        )))
        .json(&json!({})),
        &service,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read}");
    let (receipt, _) = step(&request, &mut pos).await;
    assert!(
        receipt["extensions"]["receipts"]["rooms"]
            .get(&rooms[3])
            .is_some(),
        "{receipt}"
    );
    let (..) = step(&request, &mut pos).await;

    // Asking for more state is not a quiet window: every room sends the new state.
    let wider = body(json!([
        ["m.room.create", ""],
        ["m.room.member", "$ME"],
        ["m.room.join_rules", ""]
    ]));
    let (widened, _) = step(&wider, &mut pos).await;
    assert_eq!(rooms_in(&widened).len(), ROOMS, "{widened}");
    for room in &rooms {
        assert!(
            widened["rooms"][room]["required_state"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["type"] == "m.room.join_rules"),
            "{widened}"
        );
    }
    let (..) = step(&wider, &mut pos).await;
    // Under the new configuration, idle rooms are skipped again.
    send(&rooms[9], "quiet-2").await;
    let (message, examined) = step(&wider, &mut pos).await;
    assert_eq!(rooms_in(&message), named(&[9]), "{message}");
    assert!(examined <= 2, "got {examined}");

    // Opening a room subscribes to it. Only that room is examined again: it is sent with
    // the subscription's state, and a message elsewhere still arrives alongside.
    let mut opened = wider.clone();
    opened["room_subscriptions"] = json!({
        rooms[7].clone(): {"required_state": [["m.room.power_levels", ""]], "timeline_limit": 20}
    });
    send(&rooms[1], "quiet-3").await;
    let (subscribed, examined) = step(&opened, &mut pos).await;
    let membership_batches = spy
        .snapshot()
        .iter()
        .filter(|sql| {
            sql.contains(r#"SELECT DISTINCT ON ("room_users"."room_id")"#)
                && sql.contains(r#""room_users"."state_data""#)
                && sql.contains(r#"ORDER BY "room_users"."room_id", "room_users"."id" DESC"#)
        })
        .count();
    assert_eq!(
        membership_batches, 2,
        "one batch for subscription admission and one for the final membership check"
    );
    // A change also goes out with the response after the one that first carried it.
    let returned = rooms_in(&subscribed);
    assert!(
        returned.contains(&rooms[1]) && returned.contains(&rooms[7]),
        "{subscribed}"
    );
    assert!(returned.is_subset(&named(&[1, 7, 9])), "{subscribed}");
    assert!(
        subscribed["rooms"][&rooms[7]]["required_state"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["type"] == "m.room.power_levels"),
        "{subscribed}"
    );
    // The rooms it returns, and the subscription's own membership check.
    assert!(examined <= 4, "got {examined}");
    let (..) = step(&opened, &mut pos).await;
    send(&rooms[2], "quiet-4").await;
    let (message, examined) = step(&opened, &mut pos).await;
    assert!(rooms_in(&message).contains(&rooms[2]), "{message}");
    assert!(
        rooms_in(&message).is_subset(&named(&[1, 2, 7])),
        "{message}"
    );
    assert!(examined <= 3, "got {examined}");

    // Closing it again re-examines that room alone.
    let mut closed = wider.clone();
    closed["unsubscribe_rooms"] = json!([rooms[7].clone()]);
    let (unsubscribed, examined) = step(&closed, &mut pos).await;
    assert!(
        rooms_in(&unsubscribed).is_subset(&named(&[2, 7])),
        "{unsubscribed}"
    );
    assert!(examined <= 3, "got {examined}");

    // A wider window over the same rooms needs nothing from idle rooms either.
    let (..) = step(&closed, &mut pos).await;
    let mut grown = closed.clone();
    grown["lists"]["all"]["ranges"] = json!([[0, 40]]);
    let (window, examined) = step(&grown, &mut pos).await;
    assert!(rooms_in(&window).is_subset(&named(&[2, 7])), "{window}");
    assert!(examined <= 2, "got {examined}");

    spy.assert_coverage().await;
    spy.uninstall().await;
}
