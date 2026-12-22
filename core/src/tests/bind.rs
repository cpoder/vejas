use super::{beyond_loopback, DEFAULT_HTTP_ADDR};

#[test]
fn the_default_address_stays_on_this_machine() {
    assert!(!beyond_loopback(DEFAULT_HTTP_ADDR));
    assert!(!beyond_loopback("[::1]:8686"));
}

#[test]
fn any_other_address_counts_as_reachable() {
    assert!(beyond_loopback("0.0.0.0:8686"));
    assert!(beyond_loopback("[::]:8686"));
    assert!(beyond_loopback("192.0.2.1:8686"));
    assert!(beyond_loopback("not an address"));
}
