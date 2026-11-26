// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

/// The longest server name, in UTF-8 bytes.
pub(crate) const SERVER_NAME_MAX_BYTES: usize = 128;

/// The name of a server without a `server_name` setting: the first label of `host_name`, without
/// control characters and cut to [`SERVER_NAME_MAX_BYTES`], or `Lyra` when nothing is left.
pub(crate) fn default_server_name(host_name: &str) -> String {
    let host_name: String = host_name.chars().filter(|c| !c.is_control()).collect();
    let label = host_name.split('.').next().unwrap_or_default().trim();
    let mut end = label.len().min(SERVER_NAME_MAX_BYTES);
    while !label.is_char_boundary(end) {
        end -= 1;
    }
    match label[..end].trim_end() {
        "" => "Lyra".to_string(),
        name => name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_name_is_the_first_label_of_the_host_name() {
        assert_eq!(default_server_name("media\n"), "media");
        assert_eq!(default_server_name("me\u{7}dia"), "media");
        assert_eq!(default_server_name("media.home.example"), "media");
        assert_eq!(default_server_name("  "), "Lyra");
        assert_eq!(default_server_name(".home"), "Lyra");
        assert_eq!(default_server_name("\t"), "Lyra");
        assert_eq!(
            default_server_name(&"a".repeat(SERVER_NAME_MAX_BYTES + 1)),
            "a".repeat(SERVER_NAME_MAX_BYTES)
        );
        let cut = default_server_name(&format!("{}é", "a".repeat(SERVER_NAME_MAX_BYTES - 1)));
        assert_eq!(cut, "a".repeat(SERVER_NAME_MAX_BYTES - 1));
    }
}
