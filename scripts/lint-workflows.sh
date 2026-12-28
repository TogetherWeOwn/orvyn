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

yaml_runtime=""
yaml_helper_file=""
ensure_yaml_runtime() {
  if [[ -n "$yaml_runtime" ]]; then
    return 0
  fi
  if command -v python3 >/dev/null 2>&1 && python3 -c 'import yaml' >/dev/null 2>&1; then
    yaml_runtime="python3"
    yaml_helper_file="$tmp_root/yaml_helper.py"
    cat <<'PY' > "$yaml_helper_file"
import os, re, subprocess, sys, yaml

CHECKOUT_RE = re.compile(r"^actions/checkout(?:@|$)", re.IGNORECASE)

def load_yaml_text(text):
    return yaml.safe_load(text)

def load_yaml_file(path):
    with open(path, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh.read())

def norm_rel(raw):
    s = raw.strip()
    if s.startswith("$/"):
        s = s[2:]
    while s.startswith("./"):
        s = s[2:]
    return s.rstrip("/")

def is_action_doc(doc):
    if not isinstance(doc, dict):
        return False
    runs = doc.get("runs")
    if not isinstance(runs, dict):
        return False
    using = runs.get("using")
    return isinstance(using, str) and using.strip() != ""

def is_reusable_doc(doc):
    if not isinstance(doc, dict):
        return False
    on_val = doc["on"] if "on" in doc else doc.get(True)
    if on_val == "workflow_call":
        return True
    if isinstance(on_val, list):
        return "workflow_call" in on_val
    if isinstance(on_val, dict):
        return "workflow_call" in on_val
    return False

def parse_checkout(step):
    uses = step.get("uses")
    if not isinstance(uses, str) or not CHECKOUT_RE.match(uses.strip()):
        return None
    w = step.get("with")
    if not isinstance(w, dict):
        w = {}
    repo_val = w.get("repository")
    ref_val = w.get("ref")
    path_val = w.get("path")
    same_repo = repo_val is None or str(repo_val).strip() in ("", "${{ github.repository }}")
    same_ref = ref_val is None or str(ref_val).strip() in ("", "${{ github.sha }}", "${{ github.ref }}")
    norm_path = ""
    if path_val is not None:
        p = str(path_val).strip()
        if "${{" in p:
            return None
        while p.startswith("./"):
            p = p[2:]
        p = p.rstrip("/")
        if p == ".":
            p = ""
        norm_path = p
    return (norm_path, same_repo and same_ref)

def collect_step_refs(steps):
    refs = []
    checkouts = []
    if not isinstance(steps, list):
        return refs
    for step in steps:
        if not isinstance(step, dict):
            continue
        co = parse_checkout(step)
        if co is not None:
            checkouts.append(co)
            continue
        uses = step.get("uses")
        if not isinstance(uses, str):
            continue
        u = uses.strip()
        if (u.startswith("./") or u.startswith("$/")) and "${{" not in u:
            refs.append((u, list(checkouts)))
    return refs

def resolve_ref(raw_ref, checkouts):
    is_self = raw_ref.startswith("$/")
    rel = norm_rel(raw_ref)
    if not is_self:
        for co_path, same_head in reversed(checkouts):
            if co_path == "":
                if not same_head:
                    return None
                break
            if rel == co_path or rel.startswith(co_path + "/"):
                if not same_head:
                    return None
                rel = rel[len(co_path):].lstrip("/")
                break
    return rel

def iter_file_refs(rel_file, doc):
    refs = []
    if not isinstance(doc, dict):
        return refs
    if rel_file.startswith(".github/workflows/"):
        jobs = doc.get("jobs")
        if isinstance(jobs, dict):
            for job in jobs.values():
                if not isinstance(job, dict):
                    continue
                j_uses = job.get("uses")
                if isinstance(j_uses, str):
                    u = j_uses.strip()
                    if (u.startswith("./") or u.startswith("$/")) and "${{" not in u:
                        refs.append((u, []))
                refs.extend(collect_step_refs(job.get("steps")))
    else:
        runs = doc.get("runs")
        if isinstance(runs, dict) and runs.get("using") == "composite":
            refs.extend(collect_step_refs(runs.get("steps")))
    return refs

def git_cat_exists(ref_tree, obj_path):
    p = subprocess.run(
        ["git", "cat-file", "-e", f"{ref_tree}:{obj_path}"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return p.returncode == 0

cmd = sys.argv[1]
if cmd == "materialize":
    tree_ref = sys.argv[2]
    stage_dir = sys.argv[3]
    oid_list_path = sys.argv[4]
    raw_wanted = sys.stdin.buffer.read().split(b"\0")
    wanted = {p.decode("utf-8", "surrogateescape") for p in raw_wanted if p}
    if not wanted:
        sys.exit(0)
    ls = subprocess.run(["git", "ls-tree", "-r", "-z", tree_ref], capture_output=True)
    if ls.returncode != 0:
        sys.stderr.buffer.write(ls.stderr)
        sys.exit(ls.returncode or 1)
    entries = []
    for rec in ls.stdout.split(b"\0"):
        if not rec:
            continue
        meta, path_b = rec.split(b"\t", 1)
        path = path_b.decode("utf-8", "surrogateescape")
        if path not in wanted:
            continue
        mode_b, objtype_b, oid_b = meta.split(b" ", 2)
        if objtype_b != b"blob":
            continue
        entries.append((oid_b.decode("ascii"), mode_b.decode("ascii"), path))
    if not entries:
        sys.exit(0)
    with open(oid_list_path, "wb") as fh:
        for oid, _, _ in entries:
            fh.write((oid + "\n").encode("ascii"))
    with open(oid_list_path, "rb") as in_fh:
        cat = subprocess.Popen(
            ["git", "cat-file", "--batch"],
            stdin=in_fh,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        for oid, mode, path in entries:
            hdr = cat.stdout.readline()
            if not hdr:
                sys.stderr.write(f"git cat-file --batch truncated on {path}\n")
                sys.exit(1)
            parts = hdr.rstrip(b"\r\n").split(b" ")
            if len(parts) < 3 or parts[1] == b"missing":
                sys.stderr.write(f"missing git blob {oid} for {path}\n")
                sys.exit(1)
            size = int(parts[2])
            data = cat.stdout.read(size)
            if len(data) != size:
                sys.stderr.write(f"short read for {path}\n")
                sys.exit(1)
            cat.stdout.read(1)
            dest = os.path.join(stage_dir, path)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            if mode == "120000":
                os.symlink(data.decode("utf-8", "surrogateescape"), dest)
            else:
                with open(dest, "wb") as out_fh:
                    out_fh.write(data)
                if mode == "100755":
                    os.chmod(dest, 0o755)
        err = cat.stderr.read()
        rc = cat.wait()
        if rc != 0:
            sys.stderr.buffer.write(err)
            sys.exit(rc)
    sys.exit(0)

if cmd == "is-reusable":
    text = sys.stdin.read()
    try:
        doc = load_yaml_text(text)
    except Exception:
        sys.exit(1)
    sys.exit(0 if is_reusable_doc(doc) else 1)

if cmd == "is-action-manifest":
    text = sys.stdin.read()
    try:
        doc = load_yaml_text(text)
    except Exception:
        sys.exit(1)
    sys.exit(0 if is_action_doc(doc) else 1)

if cmd == "ext-actions":
    workdir = sys.argv[2]
    sep = sys.argv.index("--", 3)
    scan_files = sys.argv[3:sep]
    candidates = sys.argv[sep + 1:]
    referenced_dirs = set()
    for rf in scan_files:
        full = os.path.join(workdir, rf)
        if not os.path.isfile(full):
            continue
        try:
            doc = load_yaml_file(full)
        except Exception:
            continue
        for raw_ref, checkouts in iter_file_refs(rf, doc):
            rel = resolve_ref(raw_ref, checkouts)
            if rel is not None:
                referenced_dirs.add(rel)
    selected = []
    seen = set()
    for cand in candidates:
        if cand in seen:
            continue
        seen.add(cand)
        full = os.path.join(workdir, cand)
        if not os.path.isfile(full):
            continue
        cand_dir = os.path.dirname(cand)
        if cand_dir in referenced_dirs:
            selected.append(cand)
            continue
        try:
            doc = load_yaml_file(full)
        except Exception:
            continue
        if is_action_doc(doc):
            selected.append(cand)
    out = sys.stdout.buffer
    for item in selected:
        out.write(item.encode("utf-8") + b"\0")
    sys.exit(0)

if cmd == "check-refs":
    workdir = sys.argv[2]
    ref_tree = sys.argv[3]
    files = sys.argv[4:]
    rc = 0
    for rf in files:
        full = os.path.join(workdir, rf)
        if not os.path.isfile(full):
            continue
        try:
            doc = load_yaml_file(full)
        except Exception as exc:
            sys.stderr.write(f"{rf}: YAML parse error: {exc}\n")
            rc = 1
            continue
        for raw_ref, checkouts in iter_file_refs(rf, doc):
            rel = resolve_ref(raw_ref, checkouts)
            if rel is None:
                continue
            if rel.startswith(".github/workflows/") and (rel.endswith(".yml") or rel.endswith(".yaml")):
                if not os.path.isfile(os.path.join(workdir, rel)):
                    sys.stderr.write(f'{rf}: missing local workflow "{raw_ref}"\n')
                    rc = 1
            else:
                prefix = f"{rel}/" if rel else ""
                ok = any(
                    os.path.isfile(os.path.join(workdir, f"{prefix}{name}"))
                    for name in ("action.yml", "action.yaml", "Dockerfile")
                )
                if not ok and ref_tree and not rel.startswith(".github/"):
                    ok = any(
                        git_cat_exists(ref_tree, f"{prefix}{name}")
                        for name in ("action.yml", "action.yaml", "Dockerfile")
                    )
                if not ok:
                    sys.stderr.write(
                        f'{rf}: missing local action "{raw_ref}" '
                        f"(expected {prefix}action.yml, action.yaml, or Dockerfile)\n"
                    )
                    rc = 1
    sys.exit(rc)

sys.stderr.write(f"unknown yaml helper command: {cmd}\n")
sys.exit(2)
PY
    return 0
  fi
  if command -v ruby >/dev/null 2>&1 && ruby -ryaml -e '' >/dev/null 2>&1; then
    yaml_runtime="ruby"
    yaml_helper_file="$tmp_root/yaml_helper.rb"
    cat <<'RB' > "$yaml_helper_file"
CHECKOUT_RE = %r{\Aactions/checkout(?:@|\z)}i

def stringify_symbols(obj)
  case obj
  when Hash
    obj.each_with_object({}) { |(k, v), h| h[stringify_symbols(k)] = stringify_symbols(v) }
  when Array
    obj.map { |v| stringify_symbols(v) }
  when Symbol
    ":#{obj}"
  else
    obj
  end
end

def load_yaml_text(text)
  stringify_symbols(YAML.safe_load(text, permitted_classes: [Date, Time, Symbol], aliases: true))
end

def load_yaml_file(path)
  load_yaml_text(File.read(path, encoding: "UTF-8"))
end

def norm_rel(raw)
  s = raw.strip
  s = s[2..] if s.start_with?("$/")
  s = s[2..] while s.start_with?("./")
  s.sub(%r{/+\z}, "")
end

def action_doc?(doc)
  return false unless doc.is_a?(Hash)
  runs = doc["runs"]
  return false unless runs.is_a?(Hash)
  using = runs["using"]
  using.is_a?(String) && !using.strip.empty?
end

def reusable_doc?(doc)
  return false unless doc.is_a?(Hash)
  on_val = doc.key?("on") ? doc["on"] : doc[true]
  return true if on_val == "workflow_call"
  return on_val.include?("workflow_call") if on_val.is_a?(Array)
  return on_val.key?("workflow_call") if on_val.is_a?(Hash)
  false
end

def parse_checkout(step)
  uses = step["uses"]
  return nil unless uses.is_a?(String) && CHECKOUT_RE.match?(uses.strip)
  w = step["with"].is_a?(Hash) ? step["with"] : {}
  repo_val = w["repository"]
  ref_val = w["ref"]
  path_val = w["path"]
  same_repo = repo_val.nil? || ["", "${{ github.repository }}"].include?(repo_val.to_s.strip)
  same_ref = ref_val.nil? || ["", "${{ github.sha }}", "${{ github.ref }}"].include?(ref_val.to_s.strip)
  norm_path = ""
  unless path_val.nil?
    p = path_val.to_s.strip
    return nil if p.include?("${{")
    p = p[2..-1] while p.start_with?("./")
    p = p.sub(%r{/+\z}, "")
    p = "" if p == "."
    norm_path = p
  end
  [norm_path, same_repo && same_ref]
end

def collect_step_refs(steps)
  refs = []
  checkouts = []
  return refs unless steps.is_a?(Array)
  steps.each do |step|
    next unless step.is_a?(Hash)
    co = parse_checkout(step)
    if co
      checkouts << co
      next
    end
    uses = step["uses"]
    next unless uses.is_a?(String)
    u = uses.strip
    if (u.start_with?("./") || u.start_with?("$/")) && !u.include?("${{")
      refs << [u, checkouts.dup]
    end
  end
  refs
end

def resolve_ref(raw_ref, checkouts)
  is_self = raw_ref.start_with?("$/")
  rel = norm_rel(raw_ref)
  unless is_self
    checkouts.reverse_each do |co_path, same_head|
      if co_path.empty?
        return nil unless same_head
        break
      end
      if rel == co_path || rel.start_with?("#{co_path}/")
        return nil unless same_head
        rel = rel[co_path.length..-1].sub(%r{\A/+}, "")
        break
      end
    end
  end
  rel
end

def iter_file_refs(rel_file, doc)
  refs = []
  return refs unless doc.is_a?(Hash)
  if rel_file.start_with?(".github/workflows/")
    jobs = doc["jobs"]
    if jobs.is_a?(Hash)
      jobs.each_value do |job|
        next unless job.is_a?(Hash)
        j_uses = job["uses"]
        if j_uses.is_a?(String)
          u = j_uses.strip
          refs << [u, []] if (u.start_with?("./") || u.start_with?("$/")) && !u.include?("${{")
        end
        refs.concat(collect_step_refs(job["steps"]))
      end
    end
  else
    runs = doc["runs"]
    if runs.is_a?(Hash) && runs["using"] == "composite"
      refs.concat(collect_step_refs(runs["steps"]))
    end
  end
  refs
end

def git_cat_exists?(ref_tree, obj_path)
  system("git", "cat-file", "-e", "#{ref_tree}:#{obj_path}", out: File::NULL, err: File::NULL)
end

cmd = ARGV[0]
case cmd
when "materialize"
  require "fileutils"
  tree_ref = ARGV[1]
  stage_dir = ARGV[2]
  oid_list_path = ARGV[3]
  $stdin.binmode
  wanted = {}
  $stdin.read.split("\0").each { |p| wanted[p] = true unless p.empty? }
  exit 0 if wanted.empty?
  ls_out = IO.popen(["git", "ls-tree", "-r", "-z", tree_ref], "rb", &:read)
  exit($?.exitstatus || 1) unless $?.success?
  entries = []
  ls_out.split("\0").each do |rec|
    next if rec.empty?
    meta, path = rec.split("\t", 2)
    next unless wanted[path]
    mode, objtype, oid = meta.split(" ", 3)
    next unless objtype == "blob"
    entries << [oid, mode, path]
  end
  exit 0 if entries.empty?
  File.open(oid_list_path, "wb") do |fh|
    entries.each { |oid, _, _| fh.write("#{oid}\n") }
  end
  File.open(oid_list_path, "rb") do |in_fh|
    IO.popen(["git", "cat-file", "--batch"], "rb", in: in_fh) do |cat|
      entries.each do |oid, mode, path|
        hdr = cat.gets
        if hdr.nil?
          $stderr.puts("git cat-file --batch truncated on #{path}")
          exit 1
        end
        parts = hdr.chomp.split(" ")
        if parts.length < 3 || parts[1] == "missing"
          $stderr.puts("missing git blob #{oid} for #{path}")
          exit 1
        end
        size = parts[2].to_i
        data = cat.read(size)
        if data.nil? || data.bytesize != size
          $stderr.puts("short read for #{path}")
          exit 1
        end
        cat.read(1)
        dest = File.join(stage_dir, path)
        FileUtils.mkdir_p(File.dirname(dest))
        if mode == "120000"
          File.symlink(data, dest)
        else
          File.binwrite(dest, data)
          File.chmod(0o755, dest) if mode == "100755"
        end
      end
    end
    exit($?.exitstatus || 1) unless $?.success?
  end
  exit 0

when "is-reusable"
  text = $stdin.read
  begin
    doc = load_yaml_text(text)
  rescue StandardError
    exit 1
  end
  exit(reusable_doc?(doc) ? 0 : 1)

when "is-action-manifest"
  text = $stdin.read
  begin
    doc = load_yaml_text(text)
  rescue StandardError
    exit 1
  end
  exit(action_doc?(doc) ? 0 : 1)

when "ext-actions"
  workdir = ARGV[1]
  sep = ARGV.index("--")
  scan_files = ARGV[2...sep]
  candidates = ARGV[(sep + 1)..] || []
  referenced_dirs = {}
  scan_files.each do |rf|
    full = File.join(workdir, rf)
    next unless File.file?(full)
    begin
      doc = load_yaml_file(full)
    rescue StandardError
      next
    end
    iter_file_refs(rf, doc).each do |raw_ref, checkouts|
      rel = resolve_ref(raw_ref, checkouts)
      referenced_dirs[rel] = true unless rel.nil?
    end
  end
  $stdout.binmode
  seen = {}
  candidates.each do |cand|
    next if seen[cand]
    seen[cand] = true
    full = File.join(workdir, cand)
    next unless File.file?(full)
    dir = File.dirname(cand)
    dir = "" if dir == "."
    if referenced_dirs[dir]
      $stdout.write("#{cand}\0")
      next
    end
    begin
      doc = load_yaml_file(full)
    rescue StandardError
      next
    end
    $stdout.write("#{cand}\0") if action_doc?(doc)
  end
  exit 0

when "check-refs"
  workdir = ARGV[1]
  ref_tree = ARGV[2]
  files = ARGV[3..] || []
  rc = 0
  files.each do |rf|
    full = File.join(workdir, rf)
    next unless File.file?(full)
    begin
      doc = load_yaml_file(full)
    rescue StandardError => e
      $stderr.puts("#{rf}: YAML parse error: #{e.message}")
      rc = 1
      next
    end
    iter_file_refs(rf, doc).each do |raw_ref, checkouts|
      rel = resolve_ref(raw_ref, checkouts)
      next if rel.nil?
      if rel.start_with?(".github/workflows/") && (rel.end_with?(".yml") || rel.end_with?(".yaml"))
        unless File.file?(File.join(workdir, rel))
          $stderr.puts("#{rf}: missing local workflow \"#{raw_ref}\"")
          rc = 1
        end
      else
        prefix = rel.empty? ? "" : "#{rel}/"
        ok = %w[action.yml action.yaml Dockerfile].any? { |n| File.file?(File.join(workdir, "#{prefix}#{n}")) }
        if !ok && !ref_tree.empty? && !rel.start_with?(".github/")
          ok = %w[action.yml action.yaml Dockerfile].any? { |n| git_cat_exists?(ref_tree, "#{prefix}#{n}") }
        end
        unless ok
          $stderr.puts("#{rf}: missing local action \"#{raw_ref}\" (expected #{prefix}action.yml, action.yaml, or Dockerfile)")
          rc = 1
        end
      end
    end
  end
  exit rc
else
  $stderr.puts("unknown yaml helper command: #{cmd}")
  exit 2
end
RB
    return 0
  fi
  echo "workflow-lint requires python3 with PyYAML or ruby with yaml" >&2
  exit 1
}

run_yaml_helper() {
  ensure_yaml_runtime
  if [[ "$yaml_runtime" == "python3" ]]; then
    python3 "$yaml_helper_file" "$@"
  else
    ruby -ryaml -rdate "$yaml_helper_file" "$@"
  fi
}

is_reusable_workflow() {
  local ref="$1" file="$2"
  git cat-file -e "$ref:$file" 2>/dev/null || return 1
  git cat-file -p "$ref:$file" | run_yaml_helper is-reusable
}

is_action_manifest_in_ref() {
  local ref="$1" file="$2"
  git cat-file -e "$ref:$file" 2>/dev/null || return 1
  git cat-file -p "$ref:$file" | run_yaml_helper is-action-manifest
}

collect_github_ref_files() {
  local workdir="$1" f
  shopt -s nullglob
  for f in "$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml; do
    printf '%s\0' "${f#"$workdir"/}"
  done
  shopt -u nullglob
  if [[ -d "$workdir/.github/actions" ]]; then
    while IFS= read -r -d '' f; do
      printf '%s\0' "${f#"$workdir"/}"
    done < <(find "$workdir/.github/actions" -type f \( -name 'action.yml' -o -name 'action.yaml' \) -print0)
  fi
}

resolve_ext_actions() {
  local workdir="$1" out_file="$2"
  shift 2
  local scan_files=() f
  while IFS= read -r -d '' f; do
    scan_files+=("$f")
  done < <(collect_github_ref_files "$workdir")
  run_yaml_helper ext-actions "$workdir" ${scan_files[@]+"${scan_files[@]}"} -- "$@" > "$out_file"
}

run_linters() {
  local workdir="$1" mode="$2" ref_tree="$3" tmp_dir="$4"
  local al_bin zm_bin rc=0 f
  al_bin=$(resolve_actionlint)
  zm_bin=$(resolve_zizmor)

  local al_args=(-shellcheck= -pyflakes= -ignore 'unexpected key "queue" for "concurrency" section')
  local zm_args=(--offline --no-progress --strict-collection)
  if [[ -f "$workdir/.github/zizmor.yml" ]]; then
    zm_args+=(--config .github/zizmor.yml)
  fi

  if [[ "$mode" == "all" ]]; then
    local wf_all=() rel_wf=() all_refs=() cand_ext=() ext_acts=() zm_targets=()
    shopt -s nullglob
    wf_all=("$workdir"/.github/workflows/*.yml "$workdir"/.github/workflows/*.yaml)
    shopt -u nullglob
    if [[ ${#wf_all[@]} -gt 0 ]]; then
      for f in "${wf_all[@]}"; do rel_wf+=("${f#"$workdir"/}"); done
    fi
    if [[ ${#rel_wf[@]} -gt 0 ]]; then
      (cd "$workdir" && "$al_bin" "${al_args[@]}" "${rel_wf[@]}") || rc=1
    fi
    local ls_out="$tmp_dir/ls_ext"
    git ls-files -z --cached --others --exclude-standard -- ':(glob)**/action.yml' ':(glob)**/action.yaml' 'action.yml' 'action.yaml' > "$ls_out"
    while IFS= read -r -d '' f; do
      case "$f" in
        .github/actions/*|.github/workflows/*) ;;
        *) cand_ext+=("$f") ;;
      esac
    done < "$ls_out"
    if [[ ${#cand_ext[@]} -gt 0 ]]; then
      resolve_ext_actions "$workdir" "$tmp_dir/ext_actions" "${cand_ext[@]}"
      while IFS= read -r -d '' f; do
        ext_acts+=("$f")
      done < "$tmp_dir/ext_actions"
    fi
    if [[ -d "$workdir/.github" ]]; then
      zm_targets+=(".github")
    fi
    if [[ ${#ext_acts[@]} -gt 0 ]]; then
      for f in "${ext_acts[@]}"; do
        case "$f" in
          .github/*) ;;
          *) zm_targets+=("$f") ;;
        esac
      done
    fi
    if [[ ${#zm_targets[@]} -gt 0 ]]; then
      (cd "$workdir" && "$zm_bin" "${zm_args[@]}" "${zm_targets[@]}") || rc=1
    fi
    while IFS= read -r -d '' f; do
      all_refs+=("$f")
    done < <(collect_github_ref_files "$workdir")
    if [[ ${#ext_acts[@]} -gt 0 ]]; then
      for f in "${ext_acts[@]}"; do all_refs+=("$f"); done
    fi
    if [[ ${#all_refs[@]} -gt 0 ]]; then
      run_yaml_helper check-refs "$workdir" "$ref_tree" "${all_refs[@]}" || rc=1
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
    local zm_targets=()
    if [[ -d "$workdir/.github" ]]; then
      zm_targets+=(".github")
    fi
    if [[ ${#staged_ext_acts[@]} -gt 0 ]]; then
      for f in "${staged_ext_acts[@]}"; do
        case "$f" in
          .github/*) ;;
          *) zm_targets+=("$f") ;;
        esac
      done
    fi
    if [[ ${#zm_targets[@]} -gt 0 ]]; then
      (cd "$workdir" && "$zm_bin" "${zm_args[@]}" "${zm_targets[@]}") || rc=1
    fi
  elif [[ ${#zm_files[@]} -gt 0 ]]; then
    (cd "$workdir" && "$zm_bin" "${zm_args[@]}" "${zm_files[@]}") || rc=1
  fi
  if [[ $ref_all -eq 1 ]]; then
    ref_files=()
    while IFS= read -r -d '' f; do
      ref_files+=("$f")
    done < <(collect_github_ref_files "$workdir")
    if [[ ${#staged_ext_acts[@]} -gt 0 ]]; then
      for f in "${staged_ext_acts[@]}"; do ref_files+=("$f"); done
    fi
  fi
  if [[ ${#ref_files[@]} -gt 0 ]]; then
    run_yaml_helper check-refs "$workdir" "$ref_tree" "${ref_files[@]}" || rc=1
  fi
  return "$rc"
}

tmp_root=$(mktemp -d)
trap 'rm -rf "$tmp_root"' EXIT

if [[ $staged -eq 0 ]]; then
  run_linters "$root" all "" "$tmp_root"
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

changed_out="$tmp_root/changed"
deleted_out="$tmp_root/deleted"
git diff-tree -r --no-renames --name-only --diff-filter=ACMR -z "$base" "$tree" -- "${pathspecs[@]}" > "$changed_out"
git diff-tree -r --no-renames --name-only --diff-filter=D -z "$base" "$tree" -- "${pathspecs[@]}" > "$deleted_out"

changed=()
while IFS= read -r -d '' f; do
  changed+=("$f")
done < "$changed_out"

deleted=()
while IFS= read -r -d '' f; do
  deleted+=("$f")
done < "$deleted_out"

if [[ ${#changed[@]} -eq 0 && ${#deleted[@]} -eq 0 ]]; then
  exit 0
fi

ensure_yaml_runtime

# Materialize raw blobs for .github/* and tracked action.{yml,yaml} from $tree
# directly via git cat-file --batch (immune to .gitattributes export-ignore and ident).
tree_files_out="$tmp_root/tree_files"
git ls-tree -r --name-only -z "$tree" > "$tree_files_out"

stage_paths=()
staged_ext_candidates=()
while IFS= read -r -d '' f; do
  case "$f" in
    .github/actions/*|.github/workflows/*)
      stage_paths+=("$f") ;;
    .github/action.yml|.github/action.yaml|.github/*/action.yml|.github/*/action.yaml)
      stage_paths+=("$f")
      staged_ext_candidates+=("$f") ;;
    .github/*)
      stage_paths+=("$f") ;;
    action.yml|action.yaml|*/action.yml|*/action.yaml)
      stage_paths+=("$f")
      staged_ext_candidates+=("$f") ;;
  esac
done < "$tree_files_out"

stage_dir="$tmp_root/stage"
mkdir -p "$stage_dir/.git"
if [[ ${#stage_paths[@]} -gt 0 ]]; then
  printf '%s\0' "${stage_paths[@]}" > "$tmp_root/stage_paths"
  run_yaml_helper materialize "$tree" "$stage_dir" "$tmp_root/stage_oids" < "$tmp_root/stage_paths"
fi

staged_ext_acts=()
if [[ ${#staged_ext_candidates[@]} -gt 0 ]]; then
  resolve_ext_actions "$stage_dir" "$tmp_root/ext_actions" "${staged_ext_candidates[@]}"
  while IFS= read -r -d '' f; do
    staged_ext_acts+=("$f")
  done < "$tmp_root/ext_actions"
fi

is_staged_ext_act() {
  local needle="$1" x
  if [[ ${#staged_ext_acts[@]} -gt 0 ]]; then
    for x in "${staged_ext_acts[@]}"; do
      [[ "$x" == "$needle" ]] && return 0
    done
  fi
  return 1
}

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
      .github/actions/*/action.yml|.github/actions/*/action.yaml|.github/actions/*/Dockerfile)
        al_all=1; ref_all=1 ;;
      action.yml|action.yaml|*/action.yml|*/action.yaml)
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
      .github/actions/*/action.yml|.github/actions/*/action.yaml)
        al_all=1; ref_all=1; zm_files+=("$f") ;;
      .github/actions/*/Dockerfile)
        al_all=1; ref_all=1 ;;
      action.yml|action.yaml|*/action.yml|*/action.yaml)
        if is_staged_ext_act "$f"; then
          al_all=1; ref_all=1; zm_files+=("$f")
        elif is_action_manifest_in_ref "$base" "$f"; then
          al_all=1; ref_all=1
        fi ;;
      .github/dependabot.yml|.github/dependabot.yaml) zm_files+=("$f") ;;
    esac
  done
fi

if [[ $al_all -eq 0 && $zm_all -eq 0 && $ref_all -eq 0 && ${#wf_files[@]} -eq 0 && ${#zm_files[@]} -eq 0 && ${#ref_files[@]} -eq 0 ]]; then
  exit 0
fi

run_linters "$stage_dir" subset "$tree" "$tmp_root"
