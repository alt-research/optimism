//! Read-only iterator over the upstream EthLib corpus, shared by host and Cannon tests.
pub(crate) fn cases() -> impl Iterator<Item = (&'static str, &'static [u8], Option<bool>)> {
    let mut data = include_bytes!("verify.bin").as_slice();
    core::iter::from_fn(move || {
        if data.is_empty() {
            return None;
        }
        let (header, rest) = data.split_at(4);
        let (name, rest) = rest.split_at(usize::from(header[0]));
        let (wire, next) = rest.split_at(usize::from(u16::from_be_bytes([header[2], header[3]])));
        data = next;
        let expected = match header[1] {
            0 => Some(false),
            1 => Some(true),
            2 => None,
            _ => panic!("invalid fixture outcome"),
        };
        Some((core::str::from_utf8(name).unwrap(), wire, expected))
    })
}
