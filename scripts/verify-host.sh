#!/usr/bin/env bash
set -euo pipefail

failures=0

pass() {
  printf '[PASS] %s\n' "$1"
}

fail() {
  printf '[FAIL] %s\n' "$1"
  printf '       remediation: %s\n' "$2"
  failures=$((failures + 1))
}

info() {
  printf '[INFO] %s\n' "$1"
}

# 1. OS and architecture
os_name="$(uname -s)"
arch="$(uname -m)"
info "detected host: os=${os_name} arch=${arch}"

case "$arch" in
  x86_64|aarch64)
    pass "architecture ${arch} is supported"
    ;;
  arm64)
    if [ "$os_name" = "Linux" ]; then
      pass "architecture ${arch} is supported"
    else
      info "architecture ${arch} (Linux equivalent: aarch64) requires a Linux host"
    fi
    ;;
  *)
    fail "unsupported architecture: ${arch}" "use an x86_64 or aarch64 Linux server"
    ;;
esac

if [ "$os_name" != "Linux" ]; then
  fail "host OS is ${os_name}, expected Linux" "run Virtax and pgvx live tests on a Linux KVM server with kernel >= 6.17"
fi

# 2. Linux kernel >= 6.17
if [ "$os_name" = "Linux" ]; then
  kernel_raw="$(uname -r)"
  kernel_base="${kernel_raw%%-*}"
  IFS='.' read -r k_major k_minor _k_rest <<< "$kernel_base"
  if [[ "$k_major" =~ ^[0-9]+$ && "$k_minor" =~ ^[0-9]+$ ]]; then
    if [ "$k_major" -gt 6 ] || { [ "$k_major" -eq 6 ] && [ "$k_minor" -ge 17 ]; }; then
      pass "Linux kernel ${kernel_raw} >= 6.17"
    else
      fail "Linux kernel ${kernel_raw} < 6.17" "boot Linux kernel 6.17 or newer (required by Virtax microVMs)"
    fi
  else
    fail "could not parse Linux kernel version from '${kernel_raw}'" "verify uname -r reports a kernel >= 6.17"
  fi
fi

# 3. /dev/kvm availability and read/write permissions
if [ -e /dev/kvm ]; then
  if [ -r /dev/kvm ] && [ -w /dev/kvm ]; then
    pass "/dev/kvm exists and is readable/writable"
  else
    fail "/dev/kvm exists but current user lacks read/write access" "run: sudo usermod -aG kvm \"$USER\" and re-login (or run as root)"
  fi
else
  fail "/dev/kvm is missing" "enable hardware virtualization (VT-x/AMD-V) or nested KVM on the host and load kvm_intel/kvm_amd"
fi

# 4. systemd presence
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  pass "systemd is active ($(systemctl --version | head -n 1))"
elif command -v systemctl >/dev/null 2>&1; then
  fail "systemctl found but systemd is not PID 1 (/run/systemd/system missing)" "boot the host with systemd as init"
else
  fail "systemd (systemctl) not found" "use a Linux distribution running systemd"
fi

# 5. glibc >= 2.34
glibc_ver=""
if command -v getconf >/dev/null 2>&1; then
  glibc_ver="$(getconf GNU_LIBC_VERSION 2>/dev/null | awk '{print $2}' || true)"
fi
if [ -z "$glibc_ver" ] && command -v ldd >/dev/null 2>&1; then
  glibc_ver="$(ldd --version 2>&1 | head -n 1 | grep -Eo '[0-9]+\.[0-9]+$' || true)"
fi

if [[ "$glibc_ver" =~ ^([0-9]+)\.([0-9]+) ]]; then
  g_major="${BASH_REMATCH[1]}"
  g_minor="${BASH_REMATCH[2]}"
  if [ "$g_major" -gt 2 ] || { [ "$g_major" -eq 2 ] && [ "$g_minor" -ge 34 ]; }; then
    pass "glibc ${glibc_ver} >= 2.34"
  else
    fail "glibc ${glibc_ver} < 2.34" "upgrade to Ubuntu 22.04+, Debian 12+, Fedora 35+, or another distro with glibc >= 2.34"
  fi
else
  fail "could not detect glibc version" "install glibc >= 2.34 and verify with: getconf GNU_LIBC_VERSION"
fi

# 6. Optional VIRTAX_API reachability check
if [ -n "${VIRTAX_API:-}" ]; then
  default_port=7400
  api_target="$VIRTAX_API"
  if [[ "$api_target" == https://* ]]; then
    default_port=443
    api_target="${api_target#https://}"
  elif [[ "$api_target" == http://* ]]; then
    default_port=80
    api_target="${api_target#http://}"
  fi
  api_target="${api_target%%/*}"

  if [[ "$api_target" == \[*\]* ]]; then
    host="${api_target#\[}"
    host="${host%%\]*}"
    rest="${api_target#*\]}"
    if [[ "$rest" == :* ]]; then
      port="${rest#:}"
    else
      port="$default_port"
    fi
  elif [[ "$api_target" == *:* ]]; then
    host="${api_target%:*}"
    port="${api_target##*:}"
  else
    host="$api_target"
    port="$default_port"
  fi

  if [[ "$port" =~ ^[0-9]+$ ]] && command -v timeout >/dev/null 2>&1; then
    if timeout 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$host" "$port" >/dev/null 2>&1; then
      pass "VIRTAX_API TCP endpoint ${host}:${port} is reachable"
    else
      fail "VIRTAX_API TCP endpoint ${host}:${port} is unreachable" "verify VIRTAX_API, firewall rules, and that the Virtax control plane is running"
    fi
  else
    info "skipping TCP reachability check for VIRTAX_API (host='${host}' port='${port}')"
  fi
else
  info "VIRTAX_API not set; skipping API reachability check"
fi

if [ "$failures" -gt 0 ]; then
  printf '\nPreflight failed with %d error(s).\n' "$failures" >&2
  exit 1
fi

printf '\nAll host preflight checks passed.\n'
