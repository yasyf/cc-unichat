#!/usr/bin/env bash
set -euo pipefail
sudo apt-get update -q
sudo apt-get install -yq software-properties-common unzip
sudo add-apt-repository -y ppa:git-core/ppa
sudo apt-get install -yq git
command -v uv || curl -LsSf https://astral.sh/uv/install.sh | sudo env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
command -v bun || curl -fsSL https://bun.sh/install | sudo env BUN_INSTALL=/usr/local bash -s bun-v1.3.14
uv sync --extra dev
