# This formula is the source of truth for the Homebrew tap. It must be copied
# into the SEPARATE repository `Awaiskhan404/homebrew-quicmq` at
# `Formula/quicmq.rb` for `brew tap awaiskhan404/quicmq` to work.
#
# The release workflow's `homebrew` job checks out that tap repo (using the
# `HOMEBREW_TAP_TOKEN` secret), rewrites the `version` line and the two `sha256`
# placeholders with the real checksums of the macOS release tarballs, then
# commits and pushes. See SETUP.md and .github/workflows/release.yml.
class Quicmq < Formula
  desc "Message broker built on QUIC with per-topic stream isolation"
  homepage "https://github.com/Awaiskhan404/quicmq"
  version "0.1.0"
  license "MIT"

  on_macos do
    on_intel do
      url "https://github.com/Awaiskhan404/quicmq/releases/download/v#{version}/quicmq-macos-x86_64.tar.gz"
      sha256 "PLACEHOLDER_UPDATED_BY_CI"
    end
    on_arm do
      url "https://github.com/Awaiskhan404/quicmq/releases/download/v#{version}/quicmq-macos-aarch64.tar.gz"
      sha256 "PLACEHOLDER_UPDATED_BY_CI"
    end
  end

  def install
    bin.install "quicmq-broker"
    bin.install "quicmq"
  end

  test do
    system "#{bin}/quicmq-broker", "--help"
    system "#{bin}/quicmq", "--help"
  end
end
