#!/usr/bin/env bash
set -euo pipefail

readonly PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
readonly INSTALLER="$PROJECT_ROOT/install-distributedworker"
readonly FAKE_PYTHON="$PROJECT_ROOT/tests/install/fixtures/fake-python"

fail() {
  printf 'installer-contract: %s\n' "$*" >&2
  exit 1
}

assert_link() {
  local path="$1"
  local expected="$2"
  [[ -L "$path" ]] || fail "expected symbolic link: $path"
  [[ "$(readlink -- "$path")" == "$expected" ]] \
    || fail "unexpected link target for $path"
}

sandbox="$(mktemp -d "${TMPDIR:-/tmp}/distributedworker-installer-contract.XXXXXX")"
cleanup() {
  rm -rf -- "$sandbox"
}
trap cleanup EXIT

bash -n "$INSTALLER"
"$INSTALLER" --help > "$sandbox/help.txt"
grep -q -- '--install-dir' "$sandbox/help.txt" || fail "help omits --install-dir"
grep -q -- '--root' "$sandbox/help.txt" || fail "help omits --root"

export DW_PYTHON="$FAKE_PYTHON"
export DW_INSTALL_DIR="$sandbox/full/venv"
export DW_BIN_DIR="$sandbox/full/bin"
export DW_EXTRAS="api,tui"
export FAKE_PYTHON_LOG="$sandbox/full-python.log"
"$INSTALLER" > "$sandbox/full-output.txt"
"$INSTALLER" > "$sandbox/full-update-output.txt"

for command_name in \
  dw dw-run distributedworker-run distributedworker-agent \
  distributedworker-api distributedworker-tui
do
  assert_link \
    "$DW_BIN_DIR/$command_name" \
    "$DW_INSTALL_DIR/bin/$command_name"
done
grep -Fq -- '-m venv' "$FAKE_PYTHON_LOG" || fail "installer did not create a venv"
grep -Fq -- '[api,tui]' "$FAKE_PYTHON_LOG" || fail "default extras were not installed"
for command_name in \
  dw dw-run distributedworker-run distributedworker-agent \
  distributedworker-api distributedworker-tui
do
  grep -Fq -- "$command_name"$'\t''--help' "$FAKE_PYTHON_LOG" \
    || fail "installed command was not startup-checked: $command_name"
done
grep -q -- 'installation complete' "$sandbox/full-output.txt" \
  || fail "success message is missing"
grep -q -- '"ok":true' "$sandbox/full-output.txt" || fail "doctor was not executed"
first_init_line="$(grep -n -m1 $'dw\tinit --root ' "$FAKE_PYTHON_LOG" | cut -d: -f1)"
first_doctor_line="$(grep -n -m1 $'dw\t--root ' "$FAKE_PYTHON_LOG" | cut -d: -f1)"
[[ -n "$first_init_line" ]] || fail "temporary doctor queue was not initialized"
[[ -n "$first_doctor_line" ]] || fail "temporary queue doctor was not executed"
((first_init_line < first_doctor_line)) || fail "temporary queue doctor ran before initialization"
grep -q -- 'installation complete' "$sandbox/full-update-output.txt" \
  || fail "installer is not safely repeatable"

export DW_EXTRAS="core"
"$INSTALLER" > "$sandbox/full-to-core-output.txt"
[[ ! -e "$DW_BIN_DIR/distributedworker-api" ]] \
  || fail "full-to-core update retained the managed API link"
[[ ! -e "$DW_BIN_DIR/distributedworker-tui" ]] \
  || fail "full-to-core update retained the managed TUI link"

export DW_INSTALL_DIR="$sandbox/core/venv"
export DW_BIN_DIR="$sandbox/core/bin"
export DW_EXTRAS="core"
export FAKE_PYTHON_LOG="$sandbox/core-python.log"
"$INSTALLER" > "$sandbox/core-output.txt"
assert_link "$DW_BIN_DIR/dw" "$DW_INSTALL_DIR/bin/dw"
[[ ! -e "$DW_BIN_DIR/distributedworker-api" ]] || fail "core install linked the API"
[[ ! -e "$DW_BIN_DIR/distributedworker-tui" ]] || fail "core install linked the TUI"

export DW_INSTALL_DIR="$sandbox/explicit/venv"
export DW_BIN_DIR="$sandbox/explicit/bin"
export DW_EXTRAS="core"
export DW_ROOT="$sandbox/explicit/queue"
export FAKE_PYTHON_LOG="$sandbox/explicit-python.log"
mkdir -p -- "$DW_ROOT"
printf 'distributedworker.queue/v1\n' > "$DW_ROOT/VERSION"
"$INSTALLER" > "$sandbox/explicit-output.txt"
grep -Fq -- $'dw\t--root '"$DW_ROOT"' queue doctor' "$FAKE_PYTHON_LOG" \
  || fail "explicit queue root was not checked"
if grep -Fq -- $'dw\tinit ' "$FAKE_PYTHON_LOG"; then
  fail "installer initialized an explicit queue root"
fi

export DW_INSTALL_DIR="$sandbox/uninitialized/venv"
export DW_BIN_DIR="$sandbox/uninitialized/bin"
export DW_ROOT="$sandbox/uninitialized/queue"
export FAKE_PYTHON_LOG="$sandbox/uninitialized-python.log"
if "$INSTALLER" > "$sandbox/uninitialized-output.txt" 2>&1; then
  fail "installer accepted an uninitialized explicit queue root"
fi
grep -q -- 'post-install queue doctor failed' "$sandbox/uninitialized-output.txt" \
  || fail "uninitialized explicit root did not produce a useful diagnostic"
[[ ! -e "$DW_ROOT/VERSION" ]] || fail "installer initialized an explicit queue root"
unset DW_ROOT

export DW_INSTALL_DIR="$sandbox/conflict/venv"
export DW_BIN_DIR="$sandbox/conflict/bin"
export DW_EXTRAS="core"
export FAKE_PYTHON_LOG="$sandbox/conflict-python.log"
mkdir -p -- "$DW_BIN_DIR"
printf 'owned by another installation\n' > "$DW_BIN_DIR/dw"
if "$INSTALLER" > "$sandbox/conflict-output.txt" 2>&1; then
  fail "installer overwrote an existing command without --force"
fi
grep -q -- 'command target already exists' "$sandbox/conflict-output.txt" \
  || fail "command conflict did not produce a useful diagnostic"
grep -q -- 'owned by another installation' "$DW_BIN_DIR/dw" \
  || fail "existing command content changed"
"$INSTALLER" --force > "$sandbox/force-output.txt"
assert_link "$DW_BIN_DIR/dw" "$DW_INSTALL_DIR/bin/dw"
find "$DW_BIN_DIR" -maxdepth 1 -name 'dw.backup.*' -type f | grep -q . \
  || fail "--force did not retain a backup of the existing command"

export DW_INSTALL_DIR="$sandbox/symlink-conflict/venv"
export DW_BIN_DIR="$sandbox/symlink-conflict/bin"
export FAKE_PYTHON_LOG="$sandbox/symlink-conflict-python.log"
mkdir -p -- "$DW_BIN_DIR" "$sandbox/external"
printf '#!/usr/bin/env bash\nexit 0\n' > "$sandbox/external/dw"
chmod +x "$sandbox/external/dw"
ln -s -- "$sandbox/external/dw" "$DW_BIN_DIR/dw"
if "$INSTALLER" > "$sandbox/symlink-conflict-output.txt" 2>&1; then
  fail "installer replaced an external symbolic link without --force"
fi
[[ "$(readlink -- "$DW_BIN_DIR/dw")" == "$sandbox/external/dw" ]] \
  || fail "installer modified an external symbolic link"

if DW_PYTHON=/bin/false \
  DW_INSTALL_DIR="$sandbox/incompatible/venv" \
  DW_BIN_DIR="$sandbox/incompatible/bin" \
  FAKE_PYTHON_LOG="$sandbox/incompatible-python.log" \
  "$INSTALLER" > "$sandbox/incompatible-output.txt" 2>&1
then
  fail "installer accepted an incompatible explicit Python"
fi
grep -q -- 'DW_PYTHON must provide Python' "$sandbox/incompatible-output.txt" \
  || fail "incompatible Python diagnostic is missing"

printf 'Installer contract passed.\n'
