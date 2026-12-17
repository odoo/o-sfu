use super::*;

#[test]
fn receiver_bwe_target_reaches_str0m_once_per_change() {
    let target = Bitrate::from_kbps(850);
    assert!(writes_bwe_target(None, target));
    assert!(!writes_bwe_target(Some(target), target));
    assert!(writes_bwe_target(Some(target), Bitrate::zero()));
    assert!(!writes_bwe_target(None, Bitrate::zero()));
}
