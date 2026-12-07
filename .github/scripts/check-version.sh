#!/bin/sh
# Checks that .lazyver.yaml holds a version that can be released:
#   - it looks like vMAJOR.MINOR.PATCH
#   - no tag with that name exists on origin
#   - it is higher than the latest v* tag on origin
#   - it is higher than the base branch's version, when BASE_REF is set (PRs)
#
# A failure almost always means the lazyver hooks were not installed when the
# commits were made: run `make version`, then commit with a conventional
# message (feat:, fix:, ...) so the hook bumps the version.
set -eu

file=.lazyver.yaml
hint="Run 'make version' (installs the lazyver git hooks) and make a conventional commit (feat:, fix:, ...) so the version is bumped."

fail() {
	echo "::error file=$file::$1"
	echo "$1" >&2
	exit 1
}

# vsort sorts vMAJOR.MINOR.PATCH lines, lowest first (POSIX sort, unlike
# GNU's sort -V, so release-check also works on macOS).
# -k1.2 skips the single-character 'v' prefix, which the regex below enforces.
vsort() {
	sort -t. -k1.2,1n -k2,2n -k3,3n
}

# newer A B succeeds when version A is strictly higher than version B
newer() {
	[ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | vsort | tail -n 1)" = "$1" ]
}

[ -f "$file" ] || fail "$file not found. $hint"
version=$(sed -n 's/^version: *//p' "$file" | tr -d "\"' ")
echo "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$' || fail "$file has an invalid version: '$version'."

# Listed once, and a failure stops here: an empty list would skip both checks.
raw_tags=$(git ls-remote --tags --refs origin 'v*') ||
	fail "Could not list the tags on origin."
tags=$(printf '%s\n' "$raw_tags" | sed 's#.*refs/tags/##')

if echo "$tags" | grep -qxF "$version"; then
	fail "Tag $version already exists. $hint"
fi

latest=$(echo "$tags" | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | vsort | tail -n 1 || true)
if [ -n "$latest" ] && ! newer "$version" "$latest"; then
	fail "$version is not higher than the latest tag $latest. $hint"
fi

if [ -n "${BASE_REF:-}" ]; then
	echo "$BASE_REF" | grep -Eq '^[A-Za-z0-9._/-]+$' || fail "Invalid BASE_REF: '$BASE_REF'."
	# A missing base branch would look like a base without .lazyver.yaml.
	git rev-parse -q --verify "origin/$BASE_REF" >/dev/null || fail "origin/$BASE_REF was not fetched."
	base=$(git show "origin/$BASE_REF:$file" 2>/dev/null | sed -n 's/^version: *//p' | tr -d "\"' " || true)
	if [ -n "$base" ] && ! newer "$version" "$base"; then
		fail "$version is not higher than $BASE_REF ($base). $hint"
	fi
fi

echo "Version $version is new (latest tag: ${latest:-none}${base:+, $BASE_REF: $base})."
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
	echo "Merging this will release **$version** (latest tag: ${latest:-none})." >>"$GITHUB_STEP_SUMMARY"
fi
