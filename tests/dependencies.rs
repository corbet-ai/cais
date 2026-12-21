//! The family's shared pieces come from their own repositories, never from the root `cai`
//! repository, which depends on them.

#[test]
fn nothing_comes_from_the_root_repository() {
    let lock = include_str!("../Cargo.lock");
    assert!(!lock.contains("corbet-ai/cai.git"));
}
