#!/bin/sh
# Prints the lyra-web commit this pipeline's image ships; see "Versions and releases" in
# docs/development.md.
set -eu

if [ -n "${CI_COMMIT_TAG:-}" ]; then
	revision=$(cat web.rev)
else
	refs=$(git ls-remote --exit-code https://github.com/lyra-org/lyra-web.git refs/heads/main)
	revision=${refs%%[!0-9a-f]*}
fi
printf '%s\n' "$revision" | grep -Eq '^[0-9a-f]{40}$' && [ "${#revision}" -eq 40 ] || {
	printf 'web revision: %s is not a full commit id\n' "$revision" >&2
	exit 1
}
printf '%s\n' "$revision"
