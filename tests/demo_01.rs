//! The team demo plays from start to end without a terminal and without a model.

use std::process::Command;

#[test]
fn the_team_demo_hands_off_and_finishes() {
    let out = Command::new(env!("CARGO_BIN_EXE_batonloom"))
        .args(["check", "--team"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{text}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for step in [
        "gave its file and checkpoint to Finisher",
        "BatonLoom rejected it",
        "approved the task",
        "+++ b/hello.js",
        "BatonLoom team check: OK",
    ] {
        assert!(text.contains(step), "no '{step}' in {text}");
    }
}
