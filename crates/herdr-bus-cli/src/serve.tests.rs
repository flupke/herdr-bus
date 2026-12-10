use herdr_bus::{Output, Start};
use serde_json::{Value, json};

use super::*;

#[test]
fn a_request_a_prune_deleted_before_its_reply_was_read_times_out_as_taken() {
    let dir = tempfile::tempdir().unwrap();
    let bus = Bus::open(&dir.path().join("bus.db")).unwrap();
    bus.declare(&Output::new("out")).unwrap();
    let answerer = bus.connect("answerer", "out", Start::Beginning).unwrap();
    let mut session = Session {
        bus,
        consumer: "asker".to_owned(),
        delivered: HashMap::new(),
        notified: false,
        asked: Vec::new(),
        nearest: None,
    };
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
    let lines: Vec<Value> = serde_json::Deserializer::from_slice(&out)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        lines,
        [json!({ "timeout": { "to": 1, "id": id, "taken": true } })]
    );
}
