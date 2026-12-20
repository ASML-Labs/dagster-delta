#!/usr/bin/env bash
# Deploys a version of the documentation to the gh-pages branch with mike.
#
# Versions are keyed on dagster-delta's minor version:
#   - push of tag dagster_delta-X.Y.Z -> docs version "X.Y". It takes the "latest" alias
#     unless a newer minor already holds it (e.g. a hotfix for an older line).
#   - push to main                    -> docs version "dev". Before the first release
#     deployed with mike, "dev" also holds "latest" so the site root and /latest/ links work.
# The site root always redirects to "latest".
#
# Reads GITHUB_REF_TYPE / GITHUB_REF_NAME (set by GitHub Actions). Extra arguments are passed
# to every mike command that writes (e.g. --push).
set -euo pipefail

mike() { uv run --locked --only-group docs mike "$@"; }

if [[ "${GITHUB_REF_TYPE}" == "tag" ]]; then
    if [[ ! "${GITHUB_REF_NAME}" =~ ^dagster_delta-([0-9]+)\.([0-9]+)\.[0-9]+$ ]]; then
        echo "Tag '${GITHUB_REF_NAME}' is not a dagster-delta release tag; nothing to deploy." >&2
        exit 1
    fi
    version="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}"

    # Version currently holding the "latest" alias, if any.
    current_latest="$(mike list --json | python3 -c '
import json, sys
print(next((v["version"] for v in json.load(sys.stdin) if "latest" in v["aliases"]), ""))
')"

    takes_latest="$(python3 - "${version}" "${current_latest}" <<'EOF'
import sys

def key(version):
    try:
        return tuple(int(part) for part in version.split("."))
    except ValueError:
        return None  # "dev" or empty: any release supersedes it

new, current = key(sys.argv[1]), key(sys.argv[2])
print("yes" if current is None or new >= current else "no")
EOF
)"

    if [[ "${takes_latest}" == "yes" ]]; then
        echo "Deploying ${version} as latest (previous latest: '${current_latest:-none}')."
        mike deploy --update-aliases "${version}" latest "$@"
    else
        echo "Deploying ${version}; latest stays on ${current_latest}."
        mike deploy "${version}" "$@"
    fi
elif [[ "${GITHUB_REF_NAME}" == "main" ]]; then
    if mike list latest > /dev/null 2>&1; then
        echo "Deploying dev."
        mike deploy dev "$@"
    else
        echo "No release deployed yet; deploying dev as latest."
        mike deploy --update-aliases dev latest "$@"
    fi
else
    echo "Docs are only deployed from main or dagster-delta release tags, not '${GITHUB_REF_NAME}'." >&2
    exit 1
fi

mike set-default latest "$@"
