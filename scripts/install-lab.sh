#!/usr/bin/env bash
# Install browserq as a systemd *user* service for the current user.
# Touches only: ~/.local/bin/browserq, ~/.config/browserq/, ~/.local/share/browserq/,
# ~/.config/systemd/user/browserq.service (+ its enable symlink), ~/.local/state/browserq/.
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"

cargo build --release --manifest-path "$repo/Cargo.toml"
"$repo/scripts/fetch-lightpanda.sh" >/dev/null

lp_dir="$HOME/.local/share/browserq/lightpanda/1.0.0"
mkdir -p "$HOME/.local/bin" "$lp_dir" "$HOME/.config/browserq" "$HOME/.config/systemd/user"
install -m 0755 "$repo/pilot-assets/lightpanda/1.0.0/lightpanda" "$lp_dir/lightpanda"
# Replace the binary atomically so a running daemon keeps its old inode.
install -m 0755 "$repo/target/release/browserq" "$HOME/.local/bin/browserq.new"
mv -f "$HOME/.local/bin/browserq.new" "$HOME/.local/bin/browserq"

cfg="$HOME/.config/browserq/config.toml"
if [[ ! -f "$cfg" ]]; then
  sed "s|^lightpanda_path = .*|lightpanda_path = \"$lp_dir/lightpanda\"|" \
    "$repo/config/pilot.toml" > "$cfg"
  chmod 0600 "$cfg"
  echo "wrote $cfg"
else
  echo "kept existing $cfg"
fi

install -m 0644 "$repo/deploy/browserq.service" "$HOME/.config/systemd/user/browserq.service"
systemctl --user daemon-reload
systemctl --user enable browserq.service
systemctl --user restart browserq.service
systemctl --user --no-pager status browserq.service | head -5
