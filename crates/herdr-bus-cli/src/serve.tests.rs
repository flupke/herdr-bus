use herdr_bus::{Output, Start};
use serde_json::{Value, json};

use super::*;

fn session(bus: Bus) -> Session {
    Session {
        bus,
        consumer: "asker".to_owned(),
        delivered: HashMap::new(),
        notified: false,
        asked: Vec::new(),
        nearest: None,
    }
}

fn lines(out: &[u8]) -> Vec<Value> {
    serde_json::Deserializer::from_slice(out)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn a_request_a_prune_deleted_before_its_reply_was_read_times_out_as_taken() {
    let dir = tempfile::tempdir().unwrap();
    let bus = Bus::open(&dir.path().join("bus.db")).unwrap();
    bus.declare(&Output::new("out")).unwrap();
    let answerer = bus.connect("answerer", "out", Start::Beginning).unwrap();
    let mut session = session(bus);
    let id = Uuid::from_u128(1);
    let mut out = Vec::new();
    session
        .answer(
            &format!(
                r#"{{"request": {{"output": "out", "message": {{"id": "{id}", "type": "t", "data": 1}}, "timeout_ms": 3600000}}}}"#
            ),
            &mut out,
        )
        .unwrap();
    let seq = Seq(1);
    session.bus.reply(seq, json!("done")).unwrap();
    session.bus.ack(answerer, seq).unwrap();
    assert_eq!(session.bus.prune(Duration::ZERO).unwrap().deleted, 1);

    out.clear();
    session.settle(&mut out).unwrap();
    assert_eq!(
        lines(&out),
        [json!({ "timeout": { "to": 1, "id": id, "taken": true } })]
    );
}

#[test]
fn a_locked_file_refuses_a_line_as_busy_and_keeps_the_session_and_its_requests() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bus.db");
    let bus = Bus::open(&path).unwrap();
    bus.declare(&Output::new("out")).unwrap();
    let mut session = session(bus);
    let ids = [Uuid::from_u128(1), Uuid::from_u128(2)];
    let mut out = Vec::new();
    for id in ids {
        let request = json!({ "request": {
            "output": "out",
            "message": { "id": id, "type": "t", "data": 1 },
            "timeout_ms": 0,
        } });
        session.answer(&request.to_string(), &mut out).unwrap();
    }
    let publish = r#"{"publish": {"output": "out", "message": {"type": "t", "data": 1}}}"#;

    out.clear();
    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    session.answer(publish, &mut out).unwrap();
    session.look(&mut out).unwrap();
    assert_eq!(lines(&out), [json!({ "busy": "database is locked" })]);

    out.clear();
    other.execute_batch("ROLLBACK").unwrap();
    session.look(&mut out).unwrap();
    assert_eq!(
        lines(&out),
        [
            json!({ "timeout": { "to": 1, "id": ids[0], "taken": false } }),
            json!({ "timeout": { "to": 2, "id": ids[1], "taken": false } }),
        ]
    );
    out.clear();
    session.answer(publish, &mut out).unwrap();
    assert_eq!(lines(&out)[0]["published"]["seq"], 3);
}
