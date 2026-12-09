# This script generates a versioned doc site in our deployment workflow. If run locally, it generates the versioned site in
# a doc/site-preview folder, illustrating what it will look like when deployed.
#
# What it does:
#   * Snapshots the current working tree's content/en/docs into content/en/docs-pre-release
#     for the "pre-release" dropdown entry (kept up to date with main).
#   * Uses git to pull content/en/docs from each tagged release at or above $min_version:
#     the newest tag replaces content/en/docs (the site's "latest" entry), each earlier
#     tag goes into its own content/en/docs-<tag> folder.
#   * Rewrites hugo.toml's [[params.versions]] block to match.
#
# Two modes:
#   * "production" (used by .github/workflows/hugo.yml): operates directly on
#     ${GITHUB_WORKSPACE}/doc/site in the CI checkout.
#   * "local" (default): mirrors doc/site -> doc/site-preview/ and does everything in the
#     mirror. doc/site itself is never modified, so you can edit it freely and commit
#     normally without the generated versioned content polluting your diff.
#     To preview: re-run this script, then `cd doc/site-preview && hugo server`.
#
# WARNING: If tags have been re-pointed on the remote, run "git fetch --tags --force" before executing this script locally

set -e

mode=${1:-"local"}
if [ $mode = "local" ]; then
  # Build a doc/site-preview/ mirror as a sibling to doc/site and run everything there.
  # rsync excludes node_modules and public/ from the copy: node_modules is then
  # symlinked back (hugo only reads from it), and public/ would just be regenerated
  # by hugo anyway.

  # cd into directory where this script is and store the pwd in script_dir
  script_dir="$(cd "$(dirname "$0")" && pwd)"
  # cd into doc site and save pwd
  src_site="$(cd "$script_dir/../../doc/site" && pwd)"
  # mark location for site-preview
  preview_site="$(dirname "$src_site")/site-preview"
  echo "Mirroring $src_site -> $preview_site"
  # remove anything there previously
  [[ "$preview_site" == */site-preview ]] || { echo "ERROR: unexpected preview path"; exit 1; }
  rm -rf "$preview_site"
  # make new site-preview
  mkdir -p "$preview_site"
  # exclude node_modules and public folder from copy based on src (hugo doesn't write public to disk)
  rsync -a --exclude='/node_modules' --exclude='/public' "$src_site/" "$preview_site/"
  if [ -d "$src_site/node_modules" ]; then
    ln -s "$src_site/node_modules" "$preview_site/node_modules"
  fi
  cd "$preview_site"
  url="http://localhost:1313/docs"
elif [ $mode = "production" ]; then
  cd ${GITHUB_WORKSPACE}/doc/site
  src_site="${GITHUB_WORKSPACE}/doc/site"
  url="https://kmwtechnology.github.io/lucille/docs"
else
  echo "Invalid mode specified: $mode"
  exit 1
fi

# Minimum version to expose on the docs site. Tags older than this are
# skipped entirely, they get no docs-<tag> folder and no dropdown entry.
min_version="0.5.10"

# Puts tags in version order, oldest first. A tag with a suffix (e.g. 1.0.0-alpha)
# is placed before the release it leads up to (1.0.0).
# Tags not in X.Y.Z or X.Y.Z-<suffix> form (e.g. v0.2.4) are skipped.
sort_tags() {
  grep -E '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$' \
    | awk '{ i = index($0, "-"); if (i) print substr($0, 1, i-1) "\t0\t" substr($0, i+1) "\t" $0; else print $0 "\t1\t\t" $0 }' \
    | sort -t "$(printf '\t')" -k1,1V -k2,2n -k3,3V \
    | cut -f4
}

# Filtered list of tags at or above min_version. sort_tags puts tags in version
# order, then awk emits everything from min_version onward.
tags=$(git tag --list | sort_tags | awk -v min="$min_version" '$0 == min { found=1 } found')

# Descending (newest-first) list used for the dropdown selector order. Reverses the list
# line by line to keep sort_tags' ordering.
tags_descending=$(echo "$tags" | awk '{ a[NR] = $0 } END { for (i = NR; i > 0; i--) print a[i] }')

# Get the latest tag; its docs will replace the working directory's docs/
latest_tag=$(echo "$tags_descending" | head -1)
echo "Latest tag: $latest_tag"

# Change any broken links to match their respective versions instead of linking to the docs folder
rewrite_links() {
  # destination folder holding this version's docs
  dest="$1"
  # the folder's own name, used as the link prefix (e.g. "docs-0.8.0")
  slug=$(basename "$dest")
  # visit every markdown file in the version folder
  find "$dest" -name '*.md' -type f | while IFS= read -r f; do
    # rewrite the three "docs/"-rooted link forms onto $slug via a temp file, then swap it in:
    #   relref:        {{< relref "docs/   swap docs/ for $slug/
    #   absolute path: ](/docs/            swap in $slug, keeping leading slash
    #   relative path: ](docs/             swap in $slug, no leading slash
    sed -e "s#{{< relref \"docs/#{{< relref \"$slug/#g" \
        -e "s#](/docs/#](/$slug/#g" \
        -e "s#](docs/#]($slug/#g" "$f" > "$f.tmp" && mv "$f.tmp" "$f"
  done
}

# Grab the doc site from the working branch for pre-release (up to date with main)
# Needs to be done before the tag loop because it wipes content/en/docs
pre_release_url="${url}-pre-release/"
echo "Creating pre-release docs snapshot from working tree"
rm -rf content/en/docs-pre-release
cp -r content/en/docs content/en/docs-pre-release
cat > content/en/docs-pre-release/_index.md << EOF
---
title: Documentation pre-release
linkTitle: Docs-pre-release
weight: 20
cascade:
  type: docs
---
EOF
# Append everything after the metadata from the working branches top level docs _index.md so the pre-release landing
# page keeps the same overview content
awk 'found{print} /^---$/{n++; if(n==2) found=1}' content/en/docs/_index.md >> content/en/docs-pre-release/_index.md

# Point pre-release's internal links at the docs-pre-release folder instead of latest
rewrite_links content/en/docs-pre-release

# Use "git archive" to extract docs from each tag into a temp directory, then
# copy them into place.

# IFS= means preserve any whitespace, read -r says to read the tag exactly as is (ignoring backslashes)
while IFS= read -r tag; do
  echo "Processing tag: $tag"

  # Check if docs exist in this tag. Use -C "$src_site" so git resolves
  # pathspecs from the real doc/site location; in local mode CWD is the
  # preview mirror, which isn't part of the tracked tree.
  git -C "$src_site" ls-tree "$tag" content/en/docs >/dev/null 2>&1 || { echo "Skipping $tag - docs not found"; continue; }

  # Make temporary directory for git archive to use, then archive the tag into it
  tmpdir=$(mktemp -d)
  git -C "$src_site" archive "$tag" content/en/docs | tar -x -C "$tmpdir"

  if [ "$tag" = "$latest_tag" ]; then
    # Latest tag replaces the main docs/ folder
    rm -rf content/en/docs
    cp -r "$tmpdir/content/en/docs" content/en/docs
    dest="content/en/docs"
  else
    # Older tags go into their own docs-{tag} folder
    dest="content/en/docs-$tag"
    cp -r "$tmpdir/content/en/docs" "$dest"

    # Update _index.md to specify title and link title
    cat > "$dest/_index.md" << EOF
---
title: Documentation $tag
linkTitle: Docs-$tag
weight: 20
cascade:
  type: docs
---
EOF
  fi

  # Point this version's internal links at its own folder instead of latest
  rewrite_links "$dest"

  rm -rf "$tmpdir"
done <<< "$tags"

# Write the version params and versions block to a temp file.
# Tags are listed in reverse version order (newest first) so the dropdown
# reads top-to-bottom from newest to oldest.
{
  printf 'version = "%s (latest)"\n' "$latest_tag"
  printf 'url_latest_version = "%s/"\n' "$url"
  printf '\n'

  # Pre-release entry at the top of the dropdown
  printf '[[params.versions]]\n'
  printf '  version = "pre-release"\n'
  printf '  url = "%s"\n' "$pre_release_url"
  printf '\n'

  # Add the latest release version next, it points to the main /docs/ path
  printf '[[params.versions]]\n'
  printf '  version = "%s (latest)"\n' "$latest_tag"
  printf '  url = "%s/"\n' "$url"
  printf '\n'

  while IFS= read -r tag; do
    # Skip the latest tag — already added above
    if [ "$tag" = "$latest_tag" ]; then continue; fi
    printf "[[params.versions]]\n"
    printf '  version = "%s"\n' "$tag"
    printf '  url = "%s-%s/"\n' "$url" "$tag"
    printf '\n'
  done <<< "$tags_descending"
} > /tmp/versions_block.txt

# Insert the versions block immediately before [params.ui] in hugo.toml.
# This placement matters: [[params.versions]] is an array-of-tables, and any
# plain key/value pairs appearing after it are parsed as properties of the
# last version entry rather than of [params] itself, which silently breaks
# things like offlineSearch, algolia_docsearch, github_repo. Anchoring on
# [params.ui] puts the versions block after all top-level [params] keys and
# right before the next sub-table header.
# Also strip any pre-existing top-level `version =` / `url_latest_version =`
# lines so we don't end up with duplicate keys (indented ones inside
# [[params.versions]] blocks are left alone).

awk '
  /^# VERSION_GENERATION_SCRIPT_PLACEHOLDER/{while((getline line < "/tmp/versions_block.txt") > 0) print line; next}
  /^version = /{next}
  /^url_latest_version = /{next}
  {print}
' hugo.toml > hugo.toml.tmp && mv hugo.toml.tmp hugo.toml