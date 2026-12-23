use std::process::Command;

use super::*;

#[test]
fn the_remote_line_passes_the_consumer_through_two_shells() {
    for consumer in ["app", "it's", "a b", "$HOME", "'", "-x"] {
        // No login shell here: the test's profile could print.
        let line = remote_line(consumer)
            .replace("sh -lc", "sh -c")
            .replace("exec herdr-bus", "printf %s");
        let output = Command::new("sh").args(["-c", &line]).output().unwrap();
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!("serve--{consumer}")
        );
    }
}

#[test]
fn a_request_on_a_silent_link_returns_by_its_deadline() {
    let mut silent = Command::new("sh");
    silent.args(["-c", r#"echo '{"ready":{}}'; exec sleep 600"#]);
    let mut client = Client::start(silent, "here", CONNECT_TIMEOUT).unwrap();
    client.grace = Duration::ZERO;
    let large = Message::new("t", serde_json::json!("x".repeat(512 * 1024)));
    for message in [large, Message::new("t", serde_json::json!(1))] {
        let asked = client.request("asks", &message, Duration::ZERO);
        assert!(matches!(asked, Err(Error::Silent(_))), "{asked:?}");
    }
}

#[test]
fn a_session_silent_before_ready_fails_by_its_deadline_and_leaves_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let fifo = folder.path().join("held");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    // Reads the FIFO to its end, which comes once every process that holds it is gone.
    let held = std::thread::spawn({
        let fifo = fifo.clone();
        move || std::fs::read(fifo).unwrap()
    });
    // `sh` opens the FIFO and writes on stderr within the deadline, which is long for that: a
    // kill before it opened the FIFO would leave the read waiting for good.
    let mut silent = Command::new("sh");
    silent
        .args(["-c", r#"exec 3>"$0"; echo 'Welcome' >&2; sleep 600; :"#])
        .arg(&fifo);
    let started = Client::start(silent, "through sh", Duration::from_secs(2));
    let Err(Error::Session(why)) = started else {
        panic!("a silent link started a session");
    };
    assert_eq!(
        why,
        "herdr-bus serve through sh did not answer within 2s: Welcome"
    );
    held.join().unwrap();
}

#[test]
fn a_call_refused_for_a_lock_is_busy_and_the_session_goes_on() {
    let mut serve = Command::new("sh");
    serve.args([
        "-c",
        r#"echo '{"ready":{}}'
read -r line; echo '{"busy":"database is locked"}'
read -r line; echo '{"error":"no message 7"}'
read -r line; echo '{"taken":{"seq":7,"state":"taken"}}'"#,
    ]);
    let client = Client::start(serve, "here", CONNECT_TIMEOUT).unwrap();
    let busy = client.take(Seq(7));
    assert!(
        matches!(&busy, Err(Error::Busy(why)) if why == "database is locked"),
        "{busy:?}"
    );
    let refused = client.take(Seq(7));
    assert!(matches!(refused, Err(Error::Session(_))), "{refused:?}");
    assert_eq!(client.take(Seq(7)).unwrap(), Take::Taken);
}
