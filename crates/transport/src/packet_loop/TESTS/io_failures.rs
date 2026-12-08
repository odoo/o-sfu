use super::*;

#[test]
fn io_categories_are_fixed_and_preserve_fallback() {
    assert_eq!(
        io_category(&io::Error::from(io::ErrorKind::PermissionDenied), true),
        RtcTransportIoFailure::ReceivePermissionDenied
    );
    assert_eq!(
        io_category(&io::Error::from(io::ErrorKind::NetworkUnreachable), false),
        RtcTransportIoFailure::SendNetworkUnavailable
    );
    assert_eq!(
        io_category(&io::Error::from(io::ErrorKind::InvalidData), false),
        RtcTransportIoFailure::SendOther
    );
}

#[test]
fn rtc_error_categories_are_fixed_and_preserve_fallback() {
    assert_eq!(
        rtc_input_category(&RtcError::Io(io::Error::other("io"))),
        RtcInputFailure::Io
    );
    assert_eq!(
        rtc_input_category(&RtcError::NoSenderSource),
        RtcInputFailure::Other
    );
}

#[test]
fn repeated_failures_are_counted_and_reported_on_next_sample() {
    let start = Instant::now();
    let mut log = FailureLog::<RtcInputFailure>::default();
    assert_eq!(log.admit(RtcInputFailure::Dtls, start), Some(0));
    assert_eq!(
        log.admit(RtcInputFailure::Dtls, start + Duration::from_secs(1)),
        None
    );
    assert_eq!(
        log.admit(RtcInputFailure::Net, start + Duration::from_secs(1)),
        Some(0)
    );
    assert_eq!(
        log.admit(RtcInputFailure::Dtls, start + Duration::from_secs(2)),
        None
    );
    assert_eq!(
        log.admit(RtcInputFailure::Dtls, start + FAILURE_LOG_INTERVAL),
        Some(2)
    );
    assert_eq!(
        log.admit(RtcInputFailure::Dtls, start + FAILURE_LOG_INTERVAL * 2),
        Some(0)
    );
}
