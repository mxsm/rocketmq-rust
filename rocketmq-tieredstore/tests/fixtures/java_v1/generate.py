# Copyright 2023 The RocketMQ Rust Authors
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


"""Rebuild Java golden data or read a fresh Rust export with Apache RocketMQ."""
import argparse
import hashlib
import shutil
import subprocess
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent


def verify_jar(jar, expected):
    if hashlib.sha256(jar.read_bytes()).hexdigest() != expected:
        raise ValueError(f"Unexpected SHA-256 for {jar.name}")


def java_classpath(working, cache):
    jars = working / "jars"
    jars.mkdir()
    for line in (HERE / "maven.sha256").read_text().splitlines():
        digest, path = line.split()
        target = jars / Path(path).name
        if cache:
            shutil.copyfile(cache / target.name, target)
        else:
            urllib.request.urlretrieve(f"https://repo.maven.apache.org/maven2/{path}", target)
        verify_jar(target, digest)
    return str(jars / "*")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-rust", type=Path, help="read a Rust export instead of generating")
    parser.add_argument("--jars", type=Path, help="offline directory with the jars in maven.sha256")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        output = args.verify_rust or work / "data"
        cmd = [
            "java",
            "--add-opens=java.base/java.nio=ALL-UNNAMED",
            "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
            f"-Djava.io.tmpdir={work}",
            f"-Duser.home={work}",
            "--class-path", java_classpath(work, args.jars),
            str(HERE / "JavaGolden.java"), str(output.resolve()), str(work / "index"),
        ]
        if args.verify_rust:
            cmd.append("verify")
        subprocess.run(cmd, cwd=work, check=True)
        if not args.verify_rust:
            shutil.copytree(output, HERE / "data", dirs_exist_ok=True)


if __name__ == "__main__":
    main()
