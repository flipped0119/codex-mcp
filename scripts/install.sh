#!/bin/sh
# Install codex-mcp from GitHub Releases (macOS / Linux, amd64 / arm64).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/flipped0119/codex-mcp/main/scripts/install.sh | sh
#   VERSION=v3.2.0 INSTALL_DIR="$HOME/.local/bin" sh install.sh
set -eu

REPO="flipped0119/codex-mcp"
BINARY="codex-mcp"
INSTALL_DIR="${INSTALL_DIR:-$HOME/.local/bin}"

log() {
  printf '%s\n' "$*"
}

fail() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

detect_os() {
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  case "$os" in
    darwin) printf 'darwin' ;;
    linux)  printf 'linux' ;;
    *)      fail "unsupported operating system: $os (supported: darwin, linux)" ;;
  esac
}

detect_arch() {
  arch="$(uname -m)"
  case "$arch" in
    x86_64|amd64)   printf 'amd64' ;;
    arm64|aarch64)  printf 'arm64' ;;
    *)              fail "unsupported architecture: $arch (supported: amd64, arm64)" ;;
  esac
}

resolve_version() {
  if [ -n "${VERSION:-}" ]; then
    case "$VERSION" in
      v*) printf '%s' "$VERSION" ;;
      *)  printf 'v%s' "$VERSION" ;;
    esac
    return
  fi

  api_url="https://api.github.com/repos/${REPO}/releases/latest"
  tag="$(curl -fsSL --proto '=https' --tlsv1.2 "$api_url" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$tag" ]; then
    fail "could not determine latest release tag from $api_url (set VERSION=vX.Y.Z to specify manually)"
  fi
  printf '%s' "$tag"
}

sha256_file() {
  file="$1"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print $1}'
  elif command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print $1}'
  else
    fail "neither shasum nor sha256sum is available to verify download integrity"
  fi
}

main() {
  need_cmd curl
  need_cmd tar
  need_cmd awk
  need_cmd sed

  os="$(detect_os)"
  arch="$(detect_arch)"
  tag="$(resolve_version)"
  case "$tag" in
    ""|.*|-*|*[!A-Za-z0-9._-]*|*..*)
      fail "invalid release tag: $tag"
      ;;
  esac
  ver="${tag#v}"
  [ -n "$ver" ] || fail "invalid release tag: $tag"

  archive="${BINARY}_${ver}_${os}_${arch}.tar.gz"
  base_url="https://github.com/${REPO}/releases/download/${tag}"
  archive_url="${base_url}/${archive}"
  checksums_url="${base_url}/checksums.txt"

  tmpdir="$(mktemp -d)"
  tmp_install=""
  cleanup() {
    rm -rf "${tmpdir:-}" "${tmp_install:-}"
  }
  trap cleanup EXIT
  trap 'trap - EXIT; cleanup; exit 130' INT
  trap 'trap - EXIT; cleanup; exit 143' TERM

  log "Downloading ${BINARY} ${tag} (${os}/${arch})..."
  curl -fsSL --proto '=https' --tlsv1.2 -o "${tmpdir}/${archive}" "$archive_url" || fail "failed to download ${archive_url}"
  curl -fsSL --proto '=https' --tlsv1.2 -o "${tmpdir}/checksums.txt" "$checksums_url" || fail "failed to download ${checksums_url}"

  expected="$(awk -v name="$archive" '$2 == name || $2 == "*" name {print $1; exit}' "${tmpdir}/checksums.txt")"
  [ -n "$expected" ] || fail "checksum entry for ${archive} not found in checksums.txt"

  actual="$(sha256_file "${tmpdir}/${archive}")"
  if [ "$expected" != "$actual" ]; then
    fail "SHA256 mismatch for ${archive}: expected ${expected}, got ${actual}"
  fi
  log "Verified SHA256 checksum."

  mkdir -p "${tmpdir}/extract"
  tar -xzf "${tmpdir}/${archive}" -C "${tmpdir}/extract"
  [ -f "${tmpdir}/extract/${BINARY}" ] || fail "binary ${BINARY} missing from archive ${archive}"

  mkdir -p "$INSTALL_DIR"
  install_path="${INSTALL_DIR}/${BINARY}"
  tmp_install="$(mktemp "${INSTALL_DIR}/.${BINARY}.XXXXXX")"
  mv "${tmpdir}/extract/${BINARY}" "$tmp_install"
  chmod 0755 "$tmp_install"
  mv "$tmp_install" "$install_path"
  tmp_install=""

  log ""
  log "Installed ${BINARY} to ${install_path}"
  "$install_path" --version || true
  log ""

  case ":${PATH:-}:" in
    *":${INSTALL_DIR}:"*) ;;
    *)
      log "Note: ${INSTALL_DIR} is not in your PATH. Add it to your shell profile:"
      log "  export PATH=\"${INSTALL_DIR}:\$PATH\""
      log ""
      ;;
  esac

  log "Next steps:"
  log "  1. Ensure OpenAI Codex CLI is installed and authenticated (codex login)"
  log "  2. Register in Claude Code (stdio auto-daemon):"
  log "       claude mcp add --transport stdio codex -- ${install_path}"
  log "  3. Or run as a Streamable HTTP daemon:"
  log "       ${install_path} daemon --socket auto --http 127.0.0.1:8765 --token-file ~/.config/codex-mcp/token"
}

main "$@"
