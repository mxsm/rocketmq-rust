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

"""Run the two-way handoff probe using the same verified dependencies as the golden producer."""
import argparse
import os
import subprocess
import tempfile
from pathlib import Path

from generate import java_classpath


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", type=Path, help="offline directory with jars from maven.sha256")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        classpath = java_classpath(Path(tmp), args.jars)
        subprocess.run([
            "cargo", "test", "-p", "rocketmq-tieredstore", "--lib",
            "java_adapter_reads_barrier_and_returns_a_new_frame", "--", "--ignored", "--nocapture",
        ], check=True, env={**os.environ, "ROCKETMQ_HANDOFF_CLASSPATH": classpath})


if __name__ == "__main__":
    main()
