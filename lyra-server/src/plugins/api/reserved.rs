// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use super::placeholder_offset;

/// Paths the server serves itself, which no plugin route may match.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReservedPaths {
    paths: Vec<ReservedPath>,
}

#[derive(Clone, Debug)]
struct ReservedPath {
    /// A literal request path, as a client sends it.
    path: String,
    /// Whether every path below `path` is reserved too.
    subtree: bool,
}

impl ReservedPaths {
    /// Reserves the request path `path` alone.
    pub(crate) fn exact(&mut self, path: impl Into<String>) {
        self.paths.push(ReservedPath {
            path: path.into(),
            subtree: false,
        });
    }

    /// Reserves the request path `path` and every path below it.
    pub(crate) fn subtree(&mut self, path: impl Into<String>) {
        self.paths.push(ReservedPath {
            path: path.into(),
            subtree: true,
        });
    }

    pub(crate) fn extend(&mut self, other: ReservedPaths) {
        self.paths.extend(other.paths);
    }

    /// The first reserved path a route at `pattern` could serve, described for an error.
    /// A case-insensitive route serves a path whose lowercase form it matches.
    pub(crate) fn overlap(&self, pattern: &str, case_insensitive: bool) -> Option<String> {
        self.paths.iter().find_map(|reserved| {
            let path = if case_insensitive {
                reserved.path.to_ascii_lowercase()
            } else {
                reserved.path.clone()
            };
            let overlaps = if reserved.subtree {
                matches_within(pattern, &path)
            } else {
                matches_path(pattern, &path)
            };
            overlaps.then(|| {
                if reserved.subtree {
                    format!("'{}' and the paths below it", reserved.path)
                } else {
                    format!("'{}'", reserved.path)
                }
            })
        })
    }
}

fn matches_path(pattern: &str, path: &str) -> bool {
    let mut router = matchit::Router::new();
    // A pattern matchit refuses is refused when its route is built; until then it counts as
    // matching, so it reserves rather than slips through.
    router.insert(pattern, ()).is_err() || router.at(path).is_ok()
}

/// Whether `pattern` matches `path` or a path below it.
fn matches_within(pattern: &str, path: &str) -> bool {
    let mut pattern_segments = pattern.trim_start_matches('/').split('/');
    for segment in path.trim_start_matches('/').split('/') {
        let Some(pattern_segment) = pattern_segments.next() else {
            return false;
        };
        if !matches_path(&format!("/{pattern_segment}"), &format!("/{segment}")) {
            return false;
        }
        if is_catch_all(pattern_segment) {
            return true;
        }
    }
    true
}

/// Whether `segment` ends in a catch-all, which matches every segment after it too.
fn is_catch_all(segment: &str) -> bool {
    placeholder_offset(segment).is_some_and(|offset| segment[offset..].starts_with("{*"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reserved() -> ReservedPaths {
        let mut paths = ReservedPaths::default();
        paths.subtree("/api");
        paths.subtree("/assets");
        paths.exact("/");
        paths.exact("/index.html");
        paths.exact("/Favicon.svg");
        paths
    }

    #[test]
    fn a_route_that_could_serve_a_reserved_path_overlaps_it() {
        let reserved = reserved();
        for pattern in [
            "/",
            "/api",
            "/api/",
            "/api/plugins",
            "/api/{*rest}",
            "/api/users/{id}",
            "/{segment}",
            "/{segment}/plugins",
            "/{segment}/{other}/deeper",
            "/{*rest}",
            "/index.html",
            "/index.{extension}",
            "/{name}.html",
            "/assets",
            "/assets/app.js",
            "/assets/{file}",
            "/a{rest}/app.js",
            "/Favicon.svg",
        ] {
            assert!(
                reserved.overlap(pattern, false).is_some(),
                "{pattern} overlaps"
            );
        }
    }

    #[test]
    fn a_route_beside_the_reserved_paths_does_not_overlap() {
        let reserved = reserved();
        for pattern in [
            "/apis",
            "/plugin",
            "/plugin/{*rest}",
            "/index.htm",
            "/index.html/extra",
            "/favicon.svg",
            "/assets2/app.js",
            "/x/{segment}",
        ] {
            assert_eq!(reserved.overlap(pattern, false), None, "{pattern}");
        }
    }

    #[test]
    fn only_an_unescaped_catch_all_matches_the_rest() {
        assert!(is_catch_all("{*rest}"));
        assert!(is_catch_all("a{*rest}"));
        assert!(!is_catch_all("{{*rest}}"));
        assert!(!is_catch_all("{rest}"));
    }

    #[test]
    fn a_case_insensitive_route_is_checked_against_the_lowercase_path() {
        let reserved = reserved();

        assert_eq!(
            reserved.overlap("/favicon.svg", true).as_deref(),
            Some("'/Favicon.svg'")
        );
        assert_eq!(
            reserved.overlap("/api/x", true).as_deref(),
            Some("'/api' and the paths below it")
        );
        assert_eq!(reserved.overlap("/plugin", true), None);
    }
}
