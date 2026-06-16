#!/bin/sh
# quicmq installer
# Usage: curl -fsSL https://awaiskhan404.github.io/quicmq/install.sh | sh
set -e

VERSION="${QUICMQ_VERSION:-latest}"
REPO="Awaiskhan404/quicmq"
INSTALL_DIR="${INSTALL_DIR:-/usr/local/bin}"

# Detect OS
OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Linux)
    case "$ARCH" in
      x86_64)  TARGET="quicmq-linux-x86_64" ;;
      aarch64) TARGET="quicmq-linux-aarch64" ;;
      armv7l)  TARGET="quicmq-linux-armv7" ;;
      *)       echo "Unsupported architecture: $ARCH"; exit 1 ;;
    esac
    ;;
  Darwin)
    case "$ARCH" in
      x86_64)  TARGET="quicmq-macos-x86_64" ;;
      arm64)   TARGET="quicmq-macos-aarch64" ;;
      *)       echo "Unsupported architecture: $ARCH"; exit 1 ;;
    esac
    ;;
  *)
    echo "Unsupported OS: $OS"
    exit 1
    ;;
esac

# Resolve latest version
if [ "$VERSION" = "latest" ]; then
  VERSION=$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" \
    | grep '"tag_name"' | sed 's/.*"tag_name": *"//;s/".*//')
fi

# Download and verify
URL="https://github.com/$REPO/releases/download/$VERSION/${TARGET}.tar.gz"
SHA_URL="${URL}.sha256"

echo "Installing quicmq $VERSION for $TARGET..."

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

curl -fsSL "$URL"     -o "$TMP/quicmq.tar.gz"
curl -fsSL "$SHA_URL" -o "$TMP/quicmq.tar.gz.sha256"

# Verify checksum
cd "$TMP"
sha256sum -c quicmq.tar.gz.sha256

tar -xzf quicmq.tar.gz

# Install
install -m 755 quicmq-broker "$INSTALL_DIR/quicmq-broker"
install -m 755 quicmq        "$INSTALL_DIR/quicmq"

echo "quicmq installed to $INSTALL_DIR"
echo "Run: quicmq-broker --help"
