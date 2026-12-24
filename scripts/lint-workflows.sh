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
    --tree) tree="$2"; shift 2 ;;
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
    if [[ "$(actionlint -version 2>/dev/null | head -n1)" == "$ACTIONLINT_VERSION" ]]; then
      command -v actionlint
      return 0
    fi
  fi
  local dir="$cache_root/actionlint-$ACTIONLINT_VERSION"
  local bin="$dir/actionlint"
  if [[ -x "$bin" ]] && [[ "$("$bin" -version 2>/dev/null | head -n1)" == "$ACTIONLINT_VERSION" ]]; then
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

run_linters() {
  local workdir="$1"
  shift
  local mode="$1"
  shift
  local al_bin zm_bin rc=0
  al_bin=$(resolve_actionlint)
  zm_bin=$(resolve_zizmor)

  local al_args=(-shellcheck= -pyflakes= -ignore 'unexpected key "queue" for "concurrency" section')
  local zm_args=(--offline --no-progress --strict-collection)
  if [[ -f "$workdir/.github/zizmor.yml" ]]; then
    zm_args+=(--config .github/zizmor.yml)
  fi

  if [[ "$mode" == "all" ]]; then
    local wf_all=()
    shopt -s nullglob
    wf_all=("$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml)
    shopt -u nullglob
    local rel_wf=()
    if [[ ${#wf_all[@]} -gt 0 ]]; then
      for f in "${wf_all[@]}"; do rel_wf+=("${f#"$workdir"/}"); done
    fi
    if [[ ${#rel_wf[@]} -gt 0 ]]; then
      (cd "$workdir" && "$al_bin" "${al_args[@]}" "${rel_wf[@]}") || rc=1
    fi
    (cd "$workdir" && "$zm_bin" "${zm_args[@]}" .github) || rc=1
    return "$rc"
  fi

  local al_all="$1" zm_all="$2"
  shift 2
  local wf_files=() zm_files=() sep=0
  for arg in "$@"; do
    if [[ "$arg" == "--" ]]; then
      sep=1
      continue
    fi
    if [[ $sep -eq 0 ]]; then
      wf_files+=("$arg")
    else
      zm_files+=("$arg")
    fi
  done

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
  return "$rc"
}

if [[ $staged -eq 0 ]]; then
  run_linters "$root" all
  exit $?
fi

changed=()
while IFS= read -r -d '' f; do
  changed+=("$f")
done < <(git diff --cached --name-only --diff-filter=ACMR -z -- \
  '.github/workflows' '.github/actions' \
  '.github/dependabot.yml' '.github/dependabot.yaml' \
  '.github/actionlint.yaml' '.github/actionlint.yml' \
  '.github/zizmor.yml' '.github/zizmor.yaml')

deleted_configs=()
while IFS= read -r -d '' f; do
  deleted_configs+=("$f")
done < <(git diff --cached --name-only --diff-filter=D -z -- \
  '.github/actionlint.yaml' '.github/actionlint.yml' \
  '.github/zizmor.yml' '.github/zizmor.yaml')

if [[ ${#changed[@]} -eq 0 && ${#deleted_configs[@]} -eq 0 ]]; then
  exit 0
fi

wf_files=()
zm_files=()
al_all=0
zm_all=0
if [[ ${#deleted_configs[@]} -gt 0 ]]; then
  for f in "${deleted_configs[@]}"; do
    case "$f" in
      .github/actionlint.yaml|.github/actionlint.yml) al_all=1 ;;
      .github/zizmor.yml|.github/zizmor.yaml) zm_all=1 ;;
    esac
  done
fi
if [[ ${#changed[@]} -gt 0 ]]; then
  for f in "${changed[@]}"; do
    case "$f" in
      .github/actionlint.yaml|.github/actionlint.yml) al_all=1 ;;
      .github/zizmor.yml|.github/zizmor.yaml) zm_all=1 ;;
      .github/workflows/*.yml|.github/workflows/*.yaml) wf_files+=("$f"); zm_files+=("$f") ;;
      .github/actions/*/action.yml|.github/actions/*/action.yaml) al_all=1; zm_files+=("$f") ;;
      .github/dependabot.yml|.github/dependabot.yaml) zm_files+=("$f") ;;
    esac
  done
fi

if [[ $al_all -eq 0 && $zm_all -eq 0 && ${#wf_files[@]} -eq 0 && ${#zm_files[@]} -eq 0 ]]; then
  exit 0
fi

[[ -n "$tree" ]] || tree=$(git write-tree)
git cat-file -e "$tree:.github" 2>/dev/null || exit 0
stage_dir=$(mktemp -d)
trap 'rm -rf "$stage_dir"' EXIT
mkdir -p "$stage_dir/.git"
git archive "$tree" .github | tar -xf - -C "$stage_dir"

run_linters "$stage_dir" subset "$al_all" "$zm_all" ${wf_files[@]+"${wf_files[@]}"} -- ${zm_files[@]+"${zm_files[@]}"}
