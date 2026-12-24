#!/usr/bin/env bash
set -euo pipefail

ACTIONLINT_VERSION="1.7.12"
ZIZMOR_VERSION="1.32.0"

root=$(git rev-parse --show-toplevel)
cd "$root"

staged=0
tree=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --staged) staged=1; shift ;;
    --tree)
      [[ $# -ge 2 && -n "$2" ]] || { echo "usage: $0 [--staged] [--tree <tree-ish>]" >&2; exit 2; }
      tree="$2"; shift 2 ;;
    *) echo "usage: $0 [--staged] [--tree <tree-ish>]" >&2; exit 2 ;;
  esac
done

sha256_check() {
  local expected="$1" file="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    printf '%s  %s\n' "$expected" "$file" | sha256sum -c - >/dev/null
  else
    printf '%s  %s\n' "$expected" "$file" | shasum -a 256 -c - >/dev/null
  fi
}

cache_root="${RUNNER_TEMP:-${XDG_CACHE_HOME:-$HOME/.cache}}/workflow-lint"

resolve_actionlint() {
  if [[ -z "${GITHUB_ACTIONS:-}" ]] && command -v actionlint >/dev/null 2>&1; then
    if [[ "$(actionlint -version 2>/dev/null | awk 'NR==1')" == "$ACTIONLINT_VERSION" ]]; then
      command -v actionlint
      return 0
    fi
  fi
  local dir="$cache_root/actionlint-$ACTIONLINT_VERSION"
  local bin="$dir/actionlint"
  if [[ -x "$bin" ]] && [[ "$("$bin" -version 2>/dev/null | awk 'NR==1')" == "$ACTIONLINT_VERSION" ]]; then
    printf '%s\n' "$bin"
    return 0
  fi
  local os arch asset sha tmp_dir
  os=$(uname -s | tr '[:upper:]' '[:lower:]')
  case "$(uname -m)" in
    x86_64|amd64) arch="amd64" ;;
    arm64|aarch64) arch="arm64" ;;
    *) echo "unsupported arch for actionlint: $(uname -m)" >&2; exit 1 ;;
  esac
  asset="actionlint_${ACTIONLINT_VERSION}_${os}_${arch}.tar.gz"
  case "${os}_${arch}" in
    linux_amd64)  sha="8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8" ;;
    linux_arm64)  sha="325e971b6ba9bfa504672e29be93c24981eeb1c07576d730e9f7c8805afff0c6" ;;
    darwin_amd64) sha="5b44c3bc2255115c9b69e30efc0fecdf498fdb63c5d58e17084fd5f16324c644" ;;
    darwin_arm64) sha="aba9ced2dee8d27fecca3dc7feb1a7f9a52caefa1eb46f3271ea66b6e0e6953f" ;;
    *) echo "unsupported platform for actionlint: ${os}_${arch}" >&2; exit 1 ;;
  esac
  mkdir -p "$dir"
  tmp_dir=$(mktemp -d "$dir/tmp.XXXXXX")
  if ! curl -fsSL --retry 3 -o "$tmp_dir/pkg.tgz" \
      "https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/${asset}" \
    || ! sha256_check "$sha" "$tmp_dir/pkg.tgz" \
    || ! tar -xzf "$tmp_dir/pkg.tgz" -C "$tmp_dir" actionlint; then
    rm -rf "$tmp_dir"
    exit 1
  fi
  chmod +x "$tmp_dir/actionlint"
  mv -f "$tmp_dir/actionlint" "$bin"
  rm -rf "$tmp_dir"
  printf '%s\n' "$bin"
}

resolve_zizmor() {
  if [[ -z "${GITHUB_ACTIONS:-}" ]] && command -v zizmor >/dev/null 2>&1; then
    if [[ "$(zizmor --version 2>/dev/null)" == "zizmor $ZIZMOR_VERSION" ]]; then
      command -v zizmor
      return 0
    fi
  fi
  local dir="$cache_root/zizmor-$ZIZMOR_VERSION"
  local bin="$dir/zizmor"
  if [[ -x "$bin" ]] && [[ "$("$bin" --version 2>/dev/null)" == "zizmor $ZIZMOR_VERSION" ]]; then
    printf '%s\n' "$bin"
    return 0
  fi
  local os arch target sha tmp_dir
  os=$(uname -s)
  arch=$(uname -m)
  case "${os}_${arch}" in
    Linux_x86_64|Linux_amd64)    target="x86_64-unknown-linux-gnu";  sha="bb110cc765eca9cd7efb2e284a956be5974c60027b0970f16397d86208a9957b" ;;
    Linux_aarch64|Linux_arm64)   target="aarch64-unknown-linux-gnu"; sha="cb152b207f815116d7fa1c1ee4614f61578803351395052908095e79adfd9fd0" ;;
    Darwin_x86_64|Darwin_amd64)  target="x86_64-apple-darwin";       sha="6983143c719ada6845a69cc4dd2bacc215f971662fecd8bbd2678388e5ce5969" ;;
    Darwin_arm64|Darwin_aarch64) target="aarch64-apple-darwin";      sha="6efed18c4539a663fd3c851a2be9533fd8456c4e646d9416206da059154a0d3c" ;;
    *) echo "unsupported platform for zizmor: ${os}_${arch}" >&2; exit 1 ;;
  esac
  mkdir -p "$dir"
  tmp_dir=$(mktemp -d "$dir/tmp.XXXXXX")
  if ! curl -fsSL --retry 3 -o "$tmp_dir/pkg.tgz" \
      "https://github.com/zizmorcore/zizmor/releases/download/v${ZIZMOR_VERSION}/zizmor-${target}.tar.gz" \
    || ! sha256_check "$sha" "$tmp_dir/pkg.tgz" \
    || ! tar -xzf "$tmp_dir/pkg.tgz" -C "$tmp_dir" zizmor; then
    rm -rf "$tmp_dir"
    exit 1
  fi
  chmod +x "$tmp_dir/zizmor"
  mv -f "$tmp_dir/zizmor" "$bin"
  rm -rf "$tmp_dir"
  printf '%s\n' "$bin"
}

is_reusable_workflow() {
  local ref="$1" file="$2"
  git cat-file -e "$ref:$file" 2>/dev/null || return 1
  git cat-file -p "$ref:$file" | awk '
    BEGIN { found = 0; in_block = 0; block_indent = -1 }
    {
      if (found) next
      sub(/\r$/, "")
      if ($0 ~ /^[ \t]*$/ || $0 ~ /^[ \t]*#/) next
      match($0, /^[ \t]*/)
      indent = RLENGTH
      if (in_block) {
        if (indent > block_indent) next
        in_block = 0
        block_indent = -1
      }
      line = $0
      sub(/[ \t]+#.*$/, "", line)
      if (line ~ /:[ \t]*[|>][0-9+-]*[ \t]*$/) {
        in_block = 1
        if (line ~ /^[ \t]*-[ \t]+/) {
          match(line, /^[ \t]*-[ \t]+/)
          block_indent = RLENGTH
        } else {
          block_indent = indent
        }
        next
      }
      if (line ~ /(^|[^A-Za-z0-9_-])workflow_call([^A-Za-z0-9_-]|$)/) {
        found = 1
        next
      }
    }
    END { exit(found ? 0 : 1) }
  '
}

check_local_action_refs() {
  local workdir="$1" ref_tree="$2"
  shift 2
  local rc=0 f
  [[ $# -gt 0 ]] || return 0
  while IFS=$'\t' read -r file lineno raw_ref; do
    [[ -n "$file" ]] || continue
    local rel="${raw_ref#\$/}"
    while [[ "$rel" == ./* ]]; do rel="${rel#./}"; done
    rel="${rel%/}"
    case "$rel" in
      .github/workflows/*.yml|.github/workflows/*.yaml)
        if [[ ! -f "$workdir/$rel" ]]; then
          printf '%s:%s: missing local workflow "%s"\n' "$file" "$lineno" "$raw_ref" >&2
          rc=1
        fi
        ;;
      *)
        local ok=0 prefix=""
        if [[ -n "$rel" ]]; then
          prefix="$rel/"
        fi
        if [[ -f "$workdir/${prefix}action.yml" || -f "$workdir/${prefix}action.yaml" || -f "$workdir/${prefix}Dockerfile" ]]; then
          ok=1
        elif [[ -n "$ref_tree" && "$rel" != .github/* ]]; then
          if git cat-file -e "$ref_tree:${prefix}action.yml" 2>/dev/null \
            || git cat-file -e "$ref_tree:${prefix}action.yaml" 2>/dev/null \
            || git cat-file -e "$ref_tree:${prefix}Dockerfile" 2>/dev/null; then
            ok=1
          fi
        fi
        if [[ $ok -eq 0 ]]; then
          printf '%s:%s: missing local action "%s" (expected %saction.yml, action.yaml, or Dockerfile)\n' \
            "$file" "$lineno" "$raw_ref" "$prefix" >&2
          rc=1
        fi
        ;;
    esac
  done < <(
    for f in "$@"; do
      [[ -f "$workdir/$f" ]] || continue
      awk -v fname="$f" '
        function strip_comment(s, i, n, ch, prev, in_dq, in_sq) {
          n = length(s); in_dq = 0; in_sq = 0
          for (i = 1; i <= n; i++) {
            ch = substr(s, i, 1)
            if (in_dq) {
              if (ch == "\\" && i < n) { i++; continue }
              if (ch == "\"") in_dq = 0
              continue
            }
            if (in_sq) {
              if (ch == "\047") {
                if (i < n && substr(s, i + 1, 1) == "\047") { i++; continue }
                in_sq = 0
              }
              continue
            }
            if (ch == "\"") { in_dq = 1; continue }
            if (ch == "\047") { in_sq = 1; continue }
            if (ch == "#" && i > 1) {
              prev = substr(s, i - 1, 1)
              if (prev == " " || prev == "\t") return substr(s, 1, i - 1)
            }
          }
          return s
        }
        function strip_quotes(s, c1, c2) {
          sub(/^[ \t]+/, "", s)
          sub(/[ \t]+$/, "", s)
          if (length(s) >= 2) {
            c1 = substr(s, 1, 1)
            c2 = substr(s, length(s), 1)
            if ((c1 == "\"" && c2 == "\"") || (c1 == "\047" && c2 == "\047")) {
              return substr(s, 2, length(s) - 2)
            }
          }
          return s
        }
        function emit_if_local(v) {
          v = strip_quotes(v)
          if (v ~ /^([.]\/|[$]\/)/ && index(v, "${{") == 0) {
            printf "%s\t%d\t%s\n", fname, FNR, v
          }
        }
        function find_key_colon(e, i, n, ch, in_dq, in_sq) {
          n = length(e); in_dq = 0; in_sq = 0
          for (i = 1; i <= n; i++) {
            ch = substr(e, i, 1)
            if (in_dq) {
              if (ch == "\\" && i < n) { i++; continue }
              if (ch == "\"") in_dq = 0
              continue
            }
            if (in_sq) {
              if (ch == "\047") {
                if (i < n && substr(e, i + 1, 1) == "\047") { i++; continue }
                in_sq = 0
              }
              continue
            }
            if (ch == "\"") { in_dq = 1; continue }
            if (ch == "\047") { in_sq = 1; continue }
            if (ch == ":") return i
          }
          return 0
        }
        function scan_flow_map(s, i, n, ch, in_dq, in_sq, depth, start, entry, ci, key, val) {
          sub(/^[ \t]*(-[ \t]+)?[{]/, "", s)
          sub(/[}][ \t]*$/, "", s)
          n = length(s)
          in_dq = 0; in_sq = 0; depth = 0; start = 1
          for (i = 1; i <= n + 1; i++) {
            ch = (i <= n) ? substr(s, i, 1) : ","
            if (in_dq) {
              if (ch == "\\" && i < n) { i++; continue }
              if (ch == "\"") in_dq = 0
              continue
            }
            if (in_sq) {
              if (ch == "\047") {
                if (i < n && substr(s, i + 1, 1) == "\047") { i++; continue }
                in_sq = 0
              }
              continue
            }
            if (ch == "\"") { in_dq = 1; continue }
            if (ch == "\047") { in_sq = 1; continue }
            if (ch == "{" || ch == "[") { depth++; continue }
            if (ch == "}" || ch == "]") { if (depth > 0) depth--; continue }
            if (ch == "," && depth == 0) {
              entry = substr(s, start, i - start)
              start = i + 1
              ci = find_key_colon(entry)
              if (ci > 0) {
                key = substr(entry, 1, ci - 1)
                sub(/^[ \t]+/, "", key)
                sub(/[ \t]+$/, "", key)
                val = substr(entry, ci + 1)
                sub(/^[ \t]+/, "", val)
                sub(/[ \t]+$/, "", val)
                if (key == "uses" || key == "\"uses\"" || key == "\047uses\047") {
                  emit_if_local(val)
                } else if (val ~ /^[{].*[}]$/) {
                  scan_flow_map(val)
                }
              }
            }
          }
        }
        BEGIN { in_block = 0; block_indent = -1 }
        {
          sub(/\r$/, "")
          if ($0 ~ /^[ \t]*$/ || $0 ~ /^[ \t]*#/) next
          match($0, /^[ \t]*/)
          indent = RLENGTH
          if (in_block) {
            if (indent > block_indent) next
            in_block = 0
            block_indent = -1
          }
          line = strip_comment($0)
          if (line ~ /:[ \t]*[|>][0-9+-]*[ \t]*$/) {
            in_block = 1
            if (line ~ /^[ \t]*-[ \t]+/) {
              match(line, /^[ \t]*-[ \t]+/)
              block_indent = RLENGTH
            } else {
              block_indent = indent
            }
            next
          }
          if (line ~ /^[ \t]*(-[ \t]+)?(uses|"uses"|\047uses\047)[ \t]*:[ \t]*/) {
            val = line
            sub(/^[ \t]*(-[ \t]+)?(uses|"uses"|\047uses\047)[ \t]*:[ \t]*/, "", val)
            emit_if_local(val)
          } else if (line ~ /^[ \t]*(-[ \t]+)?[{]/) {
            scan_flow_map(line)
          }
        }
      ' "$workdir/$f"
    done
  )
  return "$rc"
}

collect_all_ref_files() {
  local workdir="$1" ref_tree="$2" f
  shopt -s nullglob
  for f in "$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml; do
    printf '%s\0' "${f#"$workdir"/}"
  done
  shopt -u nullglob
  if [[ -n "$ref_tree" ]]; then
    while IFS= read -r -d '' f; do
      printf '%s\0' "${f#"$workdir"/}"
    done < <(find "$workdir" -type f \( -name 'action.yml' -o -name 'action.yaml' \) -print0)
  else
    if [[ -d "$workdir/.github/actions" ]]; then
      while IFS= read -r -d '' f; do
        printf '%s\0' "${f#"$workdir"/}"
      done < <(find "$workdir/.github/actions" -type f \( -name 'action.yml' -o -name 'action.yaml' \) -print0)
    fi
    while IFS= read -r -d '' f; do
      case "$f" in
        .github/actions/*) ;;
        *) printf '%s\0' "$f" ;;
      esac
    done < <(git ls-files -z -- ':(glob)**/action.yml' ':(glob)**/action.yaml' 'action.yml' 'action.yaml')
  fi
}

run_linters() {
  local workdir="$1" mode="$2" ref_tree="$3"
  local al_bin zm_bin rc=0 f
  al_bin=$(resolve_actionlint)
  zm_bin=$(resolve_zizmor)

  local al_args=(-shellcheck= -pyflakes= -ignore 'unexpected key "queue" for "concurrency" section')
  local zm_args=(--offline --no-progress --strict-collection)
  if [[ -f "$workdir/.github/zizmor.yml" ]]; then
    zm_args+=(--config .github/zizmor.yml)
  fi

  if [[ "$mode" == "all" ]]; then
    local wf_all=() rel_wf=() all_refs=()
    shopt -s nullglob
    wf_all=("$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml)
    shopt -u nullglob
    if [[ ${#wf_all[@]} -gt 0 ]]; then
      for f in "${wf_all[@]}"; do rel_wf+=("${f#"$workdir"/}"); done
    fi
    if [[ ${#rel_wf[@]} -gt 0 ]]; then
      (cd "$workdir" && "$al_bin" "${al_args[@]}" "${rel_wf[@]}") || rc=1
    fi
    (cd "$workdir" && "$zm_bin" "${zm_args[@]}" .github) || rc=1
    while IFS= read -r -d '' f; do
      all_refs+=("$f")
    done < <(collect_all_ref_files "$workdir" "$ref_tree")
    if [[ ${#all_refs[@]} -gt 0 ]]; then
      check_local_action_refs "$workdir" "$ref_tree" "${all_refs[@]}" || rc=1
    fi
    return "$rc"
  fi

  if [[ $al_all -eq 1 ]]; then
    local wf_all=()
    shopt -s nullglob
    wf_all=("$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml)
    shopt -u nullglob
    wf_files=()
    if [[ ${#wf_all[@]} -gt 0 ]]; then
      for f in "${wf_all[@]}"; do wf_files+=("${f#"$workdir"/}"); done
    fi
  fi
  if [[ ${#wf_files[@]} -gt 0 ]]; then
    (cd "$workdir" && "$al_bin" "${al_args[@]}" "${wf_files[@]}") || rc=1
  fi
  if [[ $zm_all -eq 1 ]]; then
    (cd "$workdir" && "$zm_bin" "${zm_args[@]}" .github) || rc=1
  elif [[ ${#zm_files[@]} -gt 0 ]]; then
    (cd "$workdir" && "$zm_bin" "${zm_args[@]}" "${zm_files[@]}") || rc=1
  fi
  if [[ $ref_all -eq 1 ]]; then
    ref_files=()
    while IFS= read -r -d '' f; do
      ref_files+=("$f")
    done < <(collect_all_ref_files "$workdir" "$ref_tree")
  fi
  if [[ ${#ref_files[@]} -gt 0 ]]; then
    check_local_action_refs "$workdir" "$ref_tree" "${ref_files[@]}" || rc=1
  fi
  return "$rc"
}

if [[ $staged -eq 0 ]]; then
  run_linters "$root" all ""
  exit $?
fi

[[ -n "$tree" ]] || tree=$(git write-tree)
git rev-parse --verify --quiet "${tree}^{tree}" >/dev/null || {
  echo "invalid tree: $tree" >&2
  exit 1
}

if git rev-parse --verify --quiet "HEAD^{tree}" >/dev/null 2>&1; then
  base="HEAD"
else
  base=$(git hash-object -t tree /dev/null)
fi

pathspecs=(
  '.github/workflows' '.github/actions'
  '.github/dependabot.yml' '.github/dependabot.yaml'
  '.github/actionlint.yaml' '.github/actionlint.yml'
  '.github/zizmor.yml' '.github/zizmor.yaml'
  ':(glob)**/action.yml' ':(glob)**/action.yaml' ':(glob)**/Dockerfile'
  'action.yml' 'action.yaml' 'Dockerfile'
)

changed=()
while IFS= read -r -d '' f; do
  changed+=("$f")
done < <(git diff-tree -r --no-renames --name-only --diff-filter=ACMR -z "$base" "$tree" -- "${pathspecs[@]}")

deleted=()
while IFS= read -r -d '' f; do
  deleted+=("$f")
done < <(git diff-tree -r --no-renames --name-only --diff-filter=D -z "$base" "$tree" -- "${pathspecs[@]}")

if [[ ${#changed[@]} -eq 0 && ${#deleted[@]} -eq 0 ]]; then
  exit 0
fi

wf_files=()
zm_files=()
ref_files=()
al_all=0
zm_all=0
ref_all=0

if [[ ${#deleted[@]} -gt 0 ]]; then
  for f in "${deleted[@]}"; do
    case "$f" in
      .github/actionlint.yaml|.github/actionlint.yml) al_all=1 ;;
      .github/zizmor.yml|.github/zizmor.yaml) zm_all=1 ;;
      action.yml|action.yaml|*/action.yml|*/action.yaml)
        al_all=1; ref_all=1 ;;
      .github/actions/*/Dockerfile)
        al_all=1; ref_all=1 ;;
      Dockerfile|*/Dockerfile)
        ref_all=1 ;;
      .github/workflows/*.yml|.github/workflows/*.yaml)
        al_all=1; ref_all=1 ;;
    esac
  done
fi

if [[ ${#changed[@]} -gt 0 ]]; then
  for f in "${changed[@]}"; do
    case "$f" in
      .github/actionlint.yaml|.github/actionlint.yml) al_all=1 ;;
      .github/zizmor.yml|.github/zizmor.yaml) zm_all=1 ;;
      .github/workflows/*.yml|.github/workflows/*.yaml)
        if is_reusable_workflow "$base" "$f" || is_reusable_workflow "$tree" "$f"; then
          al_all=1
        else
          wf_files+=("$f")
        fi
        zm_files+=("$f")
        ref_files+=("$f") ;;
      action.yml|action.yaml|*/action.yml|*/action.yaml)
        al_all=1
        ref_all=1
        zm_files+=("$f") ;;
      .github/actions/*/Dockerfile)
        al_all=1
        ref_all=1 ;;
      .github/dependabot.yml|.github/dependabot.yaml) zm_files+=("$f") ;;
    esac
  done
fi

if [[ $al_all -eq 0 && $zm_all -eq 0 && $ref_all -eq 0 && ${#wf_files[@]} -eq 0 && ${#zm_files[@]} -eq 0 && ${#ref_files[@]} -eq 0 ]]; then
  exit 0
fi

archive_paths=()
if git cat-file -e "$tree:.github" 2>/dev/null; then
  archive_paths+=(".github")
fi
if [[ $ref_all -eq 1 ]]; then
  while IFS= read -r -d '' f; do
    case "$f" in
      .github/*) ;;
      action.yml|action.yaml|*/action.yml|*/action.yaml)
        archive_paths+=("$f") ;;
    esac
  done < <(git ls-tree -r --name-only -z "$tree")
fi

if [[ ${#archive_paths[@]} -eq 0 ]]; then
  exit 0
fi

stage_dir=$(mktemp -d)
trap 'rm -rf "$stage_dir"' EXIT
mkdir -p "$stage_dir/.git"
git archive "$tree" "${archive_paths[@]}" | tar -xf - -C "$stage_dir"

run_linters "$stage_dir" subset "$tree"
