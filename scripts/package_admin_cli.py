#!/usr/bin/env python3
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

"""Package the Admin CLI and the entry points supported by the tagged source."""

import argparse
import gzip
import os
from pathlib import Path
import tarfile


def add_file(archive: tarfile.TarFile, path: Path, name: str, mode: int) -> None:
    entry = tarfile.TarInfo(name)
    entry.mode = mode
    entry.size = path.stat().st_size
    with path.open("rb") as source:
        archive.addfile(entry, source)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--lab-binary", type=Path, help="Required when the tagged source has the lab worker")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    binary = args.binary
    if binary.name not in ("rocketmq-admin-cli", "rocketmq-admin-cli.exe") or not binary.is_file():
        parser.error("--binary must point to rocketmq-admin-cli or rocketmq-admin-cli.exe")
    if not args.output.name.endswith(".tar.gz"):
        parser.error("--output must be a .tar.gz archive")

    root = Path(os.environ.get("RELEASE_SOURCE_ROOT", Path(__file__).resolve().parents[1]))
    # The CLI only starts a worker found beside its own executable. An archive
    # without it would offer lab and --rehearse commands that can never run.
    lab = args.lab_binary
    lab_name = f"rocketmq-lab{binary.suffix}"
    if (root / "rocketmq-lab/Cargo.toml").is_file() != (lab is not None):
        parser.error("--lab-binary must be used if and only if the tagged source has the rocketmq-lab package")
    if lab is not None and (lab.name != lab_name or not lab.is_file()):
        parser.error(f"--lab-binary must point to {lab_name}")
    # A release retry can use this packager on a tag predating the second binary.
    preview = root / "rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/bin/rocketmq_rs.rs"
    aliases = ["mqadmin-rs"]
    if preview.is_file():
        aliases.append("rocketmq-rs")
    with (
        args.output.open("wb") as output,
        gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w") as archive,
    ):
        for name in ("LICENSE-APACHE", "NOTICE"):
            add_file(archive, root / name, name, 0o644)
        target = f"bin/{binary.name}"
        add_file(archive, binary, target, 0o755)
        # Write links after their target so streaming extractors can resolve them.
        for name in aliases:
            alias = tarfile.TarInfo(f"bin/{name}{binary.suffix}")
            alias.type = tarfile.LNKTYPE
            alias.linkname = target
            alias.mode = 0o755
            archive.addfile(alias)
        if lab is not None:
            add_file(archive, lab, f"bin/{lab_name}", 0o755)
        if preview.is_file() and not binary.suffix:
            add_file(archive, Path(__file__).with_name("install_admin_cli.sh"), "install.sh", 0o755)


if __name__ == "__main__":
    main()
