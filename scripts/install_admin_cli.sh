#!/bin/sh
# Copyright 2026 The RocketMQ Rust Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Install from an extracted Linux archive. Do not replace existing commands.
set -eu
if [ "$#" -ne 1 ] || [ -z "$1" ]; then
    echo 'Usage: ./install.sh <bin-directory>' >&2
    exit 64
fi

source_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
dest=$1
mkdir -p -- "$dest"
set -- rocketmq-admin-cli mqadmin-rs
if command -v rocketmq-rs >/dev/null 2>&1 || [ -e "$dest/rocketmq-rs" ] || [ -L "$dest/rocketmq-rs" ]; then
    echo 'Keeping the existing rocketmq-rs. Use rocketmq-admin-cli or run bin/rocketmq-rs from the archive.' >&2
else
    set -- "$@" rocketmq-rs
fi

# Stage on the destination filesystem. A plain hard link cannot overwrite a
# command that appears between the PATH check and installation.
tmp=$(mktemp -- "$dest/.rocketmq-admin-cli.XXXXXXXX")
trap 'rm -f -- "$tmp"' EXIT
cat "$source_dir/bin/rocketmq-admin-cli" > "$tmp"
chmod 755 "$tmp"
for name do
    if [ -e "$dest/$name" ] || [ -L "$dest/$name" ]; then
        echo "Keeping existing $name in the destination." >&2
        continue
    fi
    ln -T -- "$tmp" "$dest/$name"
done
