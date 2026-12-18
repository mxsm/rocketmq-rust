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

"""Generate the semantic Java 5.5 compatibility inventory used by release gates."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from pathlib import PurePosixPath
import re
import sys
from typing import Any, Iterable


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = ROOT / "scripts" / "fixtures" / "java-5.5-core-inventory.json"
DEFAULT_ADMIN_MATRIX_OUTPUT = ROOT / "scripts" / "admin-operation-matrix.json"
DEFAULT_ADMIN_MATRIX_DOC_OUTPUT = ROOT / "rocketmq-doc" / "en" / "admin" / "java-55-operation-map.md"
ADMIN_CLI_ROOT = "rocketmq-tools/rocketmq-admin/rocketmq-admin-cli/src/commands"
REQUEST_CODE = "remoting/src/main/java/org/apache/rocketmq/remoting/protocol/RequestCode.java"
RESPONSE_CODES = (
    "remoting/src/main/java/org/apache/rocketmq/remoting/protocol/RemotingSysResponseCode.java",
    "remoting/src/main/java/org/apache/rocketmq/remoting/protocol/ResponseCode.java",
)
HEADER_ROOT = "remoting/src/main/java/org/apache/rocketmq/remoting/protocol/header"
BODY_ROOT = "remoting/src/main/java/org/apache/rocketmq/remoting/protocol/body"
PROXY_SERVER = "proxy/src/main/java/org/apache/rocketmq/proxy/remoting/RemotingProtocolServer.java"
ADMIN_STARTUP = "tools/src/main/java/org/apache/rocketmq/tools/command/MQAdminStartup.java"
CONTROLLER_PAYLOADS = (
    "controller/src/main/java/org/apache/rocketmq/controller/impl/task/BrokerCloseChannelRequest.java",
    "controller/src/main/java/org/apache/rocketmq/controller/impl/task/CheckNotActiveBrokerRequest.java",
    "controller/src/main/java/org/apache/rocketmq/controller/impl/task/GetBrokerLiveInfoRequest.java",
    "controller/src/main/java/org/apache/rocketmq/controller/impl/task/GetSyncStateDataRequest.java",
    "controller/src/main/java/org/apache/rocketmq/controller/impl/task/RaftBrokerHeartBeatEventRequest.java",
)
CONFIG_SOURCES = (
    "common/src/main/java/org/apache/rocketmq/common/BrokerConfig.java",
    "common/src/main/java/org/apache/rocketmq/common/ControllerConfig.java",
    "common/src/main/java/org/apache/rocketmq/common/namesrv/NamesrvConfig.java",
    "store/src/main/java/org/apache/rocketmq/store/config/MessageStoreConfig.java",
    "tieredstore/src/main/java/org/apache/rocketmq/tieredstore/MessageStoreConfig.java",
    "proxy/src/main/java/org/apache/rocketmq/proxy/config/ProxyConfig.java",
    "remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyServerConfig.java",
    "remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyClientConfig.java",
    "client/src/main/java/org/apache/rocketmq/client/ClientConfig.java",
)
REQUIRED_REQUEST_CODES = frozenset(
    {
        "DELETE_TOPIC_IN_BROKER_LIST",
        "DELETE_SUBSCRIPTION_GROUP_LIST",
        "UPDATE_AND_CREATE_SUBSCRIPTIONGROUP",
    }
)
REQUIRED_PROXY_GAPS = frozenset(
    {
        "CONSUMER_SEND_MSG_BACK",
        "END_TRANSACTION",
        "RECALL_MESSAGE",
        "POP_MESSAGE",
        "ACK_MESSAGE",
        "CHANGE_MESSAGE_INVISIBLETIME",
        "GET_CONSUMER_CONNECTION_LIST",
    }
)
CONTAINER_COMMANDS = frozenset({"AddBrokerSubCommand", "RemoveBrokerSubCommand"})
ADMIN_MODULE_ALIASES = {"metadata": "export"}
ADMIN_CLI_DOMAIN_ALIASES = {"metadata": "export", "namesrv": "nameserver"}
# The Rust CLI predates the flat mqadmin entry point. Keep its existing
# spellings and argument shapes visible alongside the Java declarations.
CLI_LONG_NAMES = {
    ("updateTopicList", "b"): "broker-addr",
    ("updateTopicList", "c"): "cluster",
    ("updateTopicList", "f"): "file",
    ("topicRoute", "l"): "listFormat",
    ("topicStatus", "c"): "clusterName",
    ("printMsgByQueue", "p"): "print",
    ("topicList", "c"): "clusterName",
    ("clusterRT", "p"): "printLog",
    ("clusterRT", "m"): "machineRoom",
    ("updateStaticTopic", "c"): "clusterName",
    ("updateStaticTopic", "b"): "brokerAddr",
    ("getBrokerLiteInfo", "c"): "clusterName",
}
CLI_SWITCHES = {
    ("deleteSubGroup", "r"),
    ("consumerProgress", "s"),
    ("cloneGroupOffset", "o"),
    ("clusterRT", "p"),
    ("sendMessage", "m"),
    ("exportMetadataInRocksDB", "j"),
    ("exportPopRecord", "d"),
}
CLI_EXPLICIT_BOOLEANS = {("topicRoute", "l"), ("consumerStatus", "s")}
ADMIN_HANDLER_OWNERS = {
    "auth": ("broker",),
    "broker": ("broker",),
    "cluster": ("nameserver", "broker"),
    "connection": ("broker",),
    "consumer": ("broker",),
    "controller": ("controller",),
    "export": ("nameserver", "broker", "local-filesystem"),
    "ha": ("broker", "controller"),
    "lite": ("nameserver", "broker"),
    "message": ("broker",),
    "namesrv": ("nameserver",),
    "offset": ("broker",),
    "producer": ("nameserver", "broker"),
    "queue": ("broker",),
    "stats": ("nameserver", "broker"),
    "topic": ("nameserver", "broker"),
}
CONSTANT_PATTERN = re.compile(r"public\s+static\s+final\s+(int|short)\s+([A-Z0-9_]+)\s*=\s*(-?\d+)\s*;")
TYPE_PATTERN = re.compile(r"\b(?:class|interface|enum|record)\s+([A-Za-z_$][A-Za-z0-9_$]*)")
FIELD_PATTERN = re.compile(
    r"^\s*(?:private|protected|public)\s+(?!static\b)(?:final\s+)?[A-Za-z0-9_$<>, ?.\[\]]+\s+"
    r"([A-Za-z_$][A-Za-z0-9_$]*)\s*(?:=|;)",
    re.MULTILINE,
)
# Keep quoted strings and character literals intact, including escaped quotes
# and comment markers inside help text.
JAVA_TOKEN = re.compile(r"""//[^\r\n]*|/\*.*?\*/|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[\w$]+|\S""", re.DOTALL)


class InventoryError(ValueError):
    """Raised when the Java source tree cannot produce a valid inventory."""


def _source(java_root: Path, relative: str) -> str:
    path = java_root / relative
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise InventoryError(f"cannot read required Java source {relative}: {error}") from error


def _symbol(source: str, relative: str) -> str:
    match = TYPE_PATTERN.search(source)
    if match is None:
        raise InventoryError(f"cannot identify Java type in {relative}")
    return match.group(1)


def _fields(source: str) -> list[str]:
    return sorted(set(FIELD_PATTERN.findall(source)))


def _constants(java_root: Path, sources: Iterable[str], purpose: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for relative in sources:
        for primitive, symbol, value in CONSTANT_PATTERN.findall(_source(java_root, relative)):
            numeric = int(value)
            classification = "raw"
            if purpose == "request" and 1014 <= numeric <= 1018:
                classification = "controller-internal-not-applicable"
            elif purpose == "request" and symbol in REQUIRED_REQUEST_CODES:
                classification = "active"
            entries.append(
                {
                    "symbol": symbol,
                    "value": numeric,
                    "primitive": primitive,
                    "purpose": f"Java {purpose} code",
                    "source": relative,
                    "classification": classification,
                    "required_active": purpose == "request" and symbol in REQUIRED_REQUEST_CODES,
                }
            )
    return sorted(entries, key=lambda item: (item["value"], item["symbol"]))


def _types(java_root: Path, relative_root: str, purpose: str) -> list[dict[str, Any]]:
    directory = java_root / relative_root
    if not directory.is_dir():
        raise InventoryError(f"required Java source directory is missing: {relative_root}")
    entries: list[dict[str, Any]] = []
    for path in sorted(directory.rglob("*.java")):
        relative = path.relative_to(java_root).as_posix()
        source = _source(java_root, relative)
        entries.append(
            {
                "symbol": _symbol(source, relative),
                "purpose": purpose,
                "source": relative,
                "fields": _fields(source),
                "classification": "raw",
            }
        )
    return entries


def _controller_payloads(java_root: Path) -> list[dict[str, Any]]:
    entries = []
    for relative in CONTROLLER_PAYLOADS:
        source = _source(java_root, relative)
        entries.append(
            {
                "symbol": _symbol(source, relative),
                "purpose": "Java JRaft Controller internal payload",
                "source": relative,
                "fields": _fields(source),
                "classification": "controller-internal-not-applicable",
            }
        )
    return sorted(entries, key=lambda item: item["symbol"])


def _proxy_routes(java_root: Path) -> list[dict[str, Any]]:
    source = _source(java_root, PROXY_SERVER)
    pattern = re.compile(
        r"registerProcessor\(RequestCode\.([A-Z0-9_]+),\s*([A-Za-z0-9_.]+),\s*(?:this\.)?([A-Za-z0-9_]+)\)"
    )
    entries = [
        {
            "request_code": code,
            "handler": handler,
            "executor": executor,
            "purpose": "Java Proxy remoting route",
            "source": PROXY_SERVER,
            "classification": "active",
            "required_gap": code in REQUIRED_PROXY_GAPS,
        }
        for code, handler, executor in pattern.findall(source)
    ]
    return sorted(entries, key=lambda item: item["request_code"])


def _java_tokens(source: str) -> list[str]:
    return [token for token in JAVA_TOKEN.findall(source) if not token.startswith(("//", "/*"))]


def _admin_options(source: str, relative: str) -> list[dict[str, Any]]:
    """Read the Commons CLI constructors used by the Java 5.5 commands."""
    tokens = _java_tokens(source)
    options = {}
    for i, token in enumerate(tokens):
        if token == "Option" and tokens[i + 1 : i + 3] == [".", "builder"]:
            raise InventoryError(f"unsupported Option builder in {relative}")
        if token not in ("Option", "addOption") or tokens[i + 1 : i + 2] != ["("]:
            continue
        # Both new Option(...) and addOption(...) can take four arguments.
        # An addOption call with a single variable or nested constructor
        # references a declaration that we count at its construction site.
        args = tokens[i + 2 : i + 8]
        if token == "addOption" and (args[:1] == ["new"] or args[1:2] == [")"]):
            continue
        if (
            args[1::2] != [",", ",", ","]
            or not re.fullmatch(r'null|"[a-zA-Z0-9_-]+"', args[0])
            or not re.fullmatch(r'null|"[a-zA-Z0-9_ -]+"', args[2])
            or args[4] not in ("true", "false")
        ):
            raise InventoryError(f"unsupported Option constructor in {relative}")
        short = json.loads(args[0])
        long = (json.loads(args[2]) or "").strip() or None
        if not short and not long:
            raise InventoryError(f"unnamed Option in {relative}")
        # Commons CLI keys options by the short name when present. The
        # second resetOffsetByTime -c (cluster) replaces the old cplus flag.
        options[short or long] = {"short": short, "long": long, "takes_value": args[4] == "true"}
    return list(options.values())


def _cli_option_mapping(command: str, option: dict[str, Any]) -> None:
    short = option["short"]
    key = (command, short)
    long = CLI_LONG_NAMES.get(key, option["long"])
    if key == ("topicList", "c"):
        option["cli_takes_value"] = True
        note = "Rust filters by a specific cluster name. The Java all-cluster display switch is unavailable."
    elif key in CLI_SWITCHES:
        option["cli_takes_value"] = False
        note = "Rust uses a switch. Pass the flag alone to enable it and omit it to disable it."
    elif key in CLI_EXPLICIT_BOOLEANS:
        option["cli_takes_value"] = True
        note = "Rust takes an explicit true or false value for this display option."
    elif short == "bn":
        note = "The Rust CLI expands -bn to --brokerName before parsing."
    elif short and len(short) > 1:
        note = "Use the long name because Rust short options have one character."
    elif key in CLI_LONG_NAMES:
        note = "The short name works in both CLIs. Rust retains its original long name."
    else:
        return
    option.update(cli_option=f"--{long}", compatibility_note=note)


def _command_options(command: str, source: str, relative: str) -> list[dict[str, Any]]:
    options = _admin_options(source, relative)
    for option in options:
        _cli_option_mapping(command, option)
    return options


def _admin_operations(java_root: Path) -> list[dict[str, Any]]:
    source = _source(java_root, ADMIN_STARTUP)
    startup = " ".join(token for token in _java_tokens(source) if not token.startswith(('"', "'")))
    symbols = re.findall(r"\binitCommand \( new ([A-Za-z0-9_]+) \( \) \) ;", startup)
    command_root = java_root / "tools/src/main/java/org/apache/rocketmq/tools/command"
    by_name = {path.name: path for path in command_root.rglob("*.java")}
    entries = []
    for symbol in symbols:
        path = by_name.get(f"{symbol}.java")
        if path is None:
            raise InventoryError(f"cannot locate Admin command source for {symbol}")
        relative = path.relative_to(java_root).as_posix()
        command_source = _source(java_root, relative)
        command_match = re.search(
            r"String\s+commandName\s*\(\s*\)\s*\{.*?return\s+\"([^\"]+)\"\s*;",
            command_source,
            re.DOTALL,
        )
        entries.append(
            {
                "symbol": symbol,
                "command": command_match.group(1) if command_match else None,
                "purpose": "Java mqadmin operation",
                "source": relative,
                "classification": "excluded-broker-container" if symbol in CONTAINER_COMMANDS else "active",
            }
        )
    return entries


def _rust_source(rust_root: Path, relative: str) -> str:
    path = rust_root / relative
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise InventoryError(f"cannot read required Rust source {relative}: {error}") from error


def _admin_cli_index(rust_root: Path) -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    command_root = rust_root / ADMIN_CLI_ROOT
    if not command_root.is_dir():
        raise InventoryError(f"required Rust Admin CLI source directory is missing: {ADMIN_CLI_ROOT}")

    command_types: dict[tuple[str, str], str] = {}
    command_pattern = re.compile(
        r'#\[command\((?:(?!#\[command).)*?name\s*=\s*"([^"]+)"'
        r'(?:(?!#\[command).)*?\)\]\s*[A-Za-z0-9_]+\(([A-Za-z0-9_]+)\)',
        re.DOTALL,
    )
    for module_path in sorted(command_root.glob("*.rs")):
        relative = module_path.relative_to(rust_root).as_posix()
        for command, command_type in command_pattern.findall(_rust_source(rust_root, relative)):
            key = (module_path.stem, command)
            if key in command_types:
                raise InventoryError(f"duplicate Rust Admin CLI command mapping: {key}")
            command_types[key] = command_type

    struct_sources: dict[str, str] = {}
    for path in sorted(command_root.rglob("*.rs")):
        relative = path.relative_to(rust_root).as_posix()
        for command_type in re.findall(r"pub\s+struct\s+([A-Za-z0-9_]+)", _rust_source(rust_root, relative)):
            previous = struct_sources.setdefault(command_type, relative)
            if previous != relative:
                raise InventoryError(f"duplicate Rust Admin CLI command type: {command_type}")
    return command_types, struct_sources


def _admin_side_effect(command: str) -> dict[str, Any]:
    if command == "queryMsgById":
        return {
            "class": "read-only-query",
            "description": "The default lookup reads a message without sending it.",
            "option_effects": [
                {"when": "-g GROUP -d CLIENT", "class": "message-io", "description": "Deliver to the specified client."},
                {"when": "-s true", "class": "message-io", "description": "Resend the message."},
            ],
        }
    if command.startswith(("export", "rocksDBConfigToJson")):
        return {
            "class": "local-artifact-write",
            "description": "Reads administrative state and writes only the explicitly selected local export artifact.",
        }
    if command.startswith(("send", "checkMsgSendRT", "clusterRT")):
        return {
            "class": "message-io",
            "description": "Produces test or user-selected messages while preserving the command-specific remote result.",
        }
    if command.startswith(
        (
            "add",
            "clean",
            "clone",
            "copy",
            "create",
            "delete",
            "elect",
            "remove",
            "remapping",
            "reset",
            "set",
            "skip",
            "start",
            "switch",
            "trigger",
            "update",
            "wipe",
        )
    ):
        return {
            "class": "remote-state-mutation",
            "description": "Mutates only the command-selected RocketMQ resource and reports partial remote failures.",
        }
    return {
        "class": "read-only-query",
        "description": "Reads administrative state without intentionally mutating remote RocketMQ resources.",
    }


def _typed_names(source: str, suffix: str, excluded: frozenset[str]) -> list[str]:
    return sorted(
        {
            value
            for value in re.findall(rf"\b([A-Z][A-Za-z0-9_]*{suffix})\b", source)
            if value not in excluded
        }
    )


def _admin_core_methods(rust_source: str) -> list[str]:
    return sorted(set(re.findall(r"([A-Za-z][A-Za-z0-9_]*Service::[A-Za-z0-9_]+)", rust_source)))


def generate_admin_operation_matrix(
    inventory: dict[str, Any],
    *,
    java_root: Path,
    rust_root: Path = ROOT,
) -> dict[str, Any]:
    command_types, struct_sources = _admin_cli_index(rust_root)
    operations: list[dict[str, Any]] = []

    for java_operation in inventory["admin_operations"]:
        symbol = java_operation["symbol"]
        command = java_operation["command"]
        java_source = java_operation["source"]
        java_command_source = _source(java_root, java_source)
        java_request_codes = sorted(set(re.findall(r"RequestCode\.([A-Z0-9_]+)", java_command_source)))
        source_domain = PurePosixPath(java_source).parent.name
        module = ADMIN_MODULE_ALIASES.get(source_domain, source_domain)
        cli_domain = ADMIN_CLI_DOMAIN_ALIASES.get(source_domain, source_domain)
        excluded = symbol in CONTAINER_COMMANDS

        base: dict[str, Any] = {
            "operation_id": f"mqadmin.{cli_domain}.{command}",
            "java_symbol": symbol,
            "java_command": command,
            "java_method": f"{symbol}.execute(CommandLine, RPCHook)",
            "java_request_codes": java_request_codes,
            "java_request_code_resolution": "direct-command-source"
            if java_request_codes
            else "delegated-to-java-admin-api",
            "java_source": java_source,
            "classification": "excluded" if excluded else "active",
            "exclusion_reason": "BrokerContainer" if excluded else None,
        }
        options = _command_options(command, java_command_source, java_source)
        if excluded:
            base.update(
                {
                    "rust_admin_core_methods": [],
                    "cli_command_id": None,
                    "tui_command_id": None,
                    "status": "excluded",
                    "status_reason": "BrokerContainer is outside the RocketMQ-rust 1.0 core release scope.",
                    "java_options": options,
                }
            )
            operations.append(base)
            continue

        command_type = command_types.get((module, command))
        if command_type is None:
            raise InventoryError(f"Rust Admin CLI command is missing for Java operation {symbol}/{command}")
        rust_cli_source = struct_sources.get(command_type)
        if rust_cli_source is None:
            raise InventoryError(f"Rust Admin CLI type source is missing: {command_type}")
        rust_source = _rust_source(rust_root, rust_cli_source)
        core_methods = _admin_core_methods(rust_source)
        if not core_methods:
            raise InventoryError(f"Rust Admin Core method is missing for {cli_domain}.{command}")

        request_types = _typed_names(rust_source, "Request", frozenset()) or [f"{command_type} arguments"]
        response_types = _typed_names(
            rust_source,
            "Result",
            frozenset({"Result", "RocketMQResult"}),
        ) or ["RocketMQResult<()> status"]
        base.update(
            {
                "rust_admin_core_methods": core_methods,
                "cli_command_id": f"{cli_domain}.{command}",
                "tui_command_id": None,
                "rust_cli_source": rust_cli_source,
                "handler_owners": list(ADMIN_HANDLER_OWNERS[module]),
                "authorization": {
                    "context": "AdminCredentials",
                    "enforcement": "Remoting ACL or target-service authorization",
                    "permission": "command-specific resource permission",
                },
                "typed_request": request_types,
                "typed_response": response_types,
                "expected_side_effects": _admin_side_effect(command),
                "error_mapping": {
                    "success": "CLI exit 0",
                    "runtime_or_authorization_error": "typed RocketMQ error mapped to non-zero CLI exit",
                    "usage_or_unknown_command": "Clap usage exit 2",
                },
                "test_id": f"G05-{symbol}",
                "test_command": [
                    "cargo test -p rocketmq-admin-core --test java_operation_golden",
                    "cargo test -p rocketmq-admin-cli --test operation_exit_codes",
                ],
                "status": "alternative-equivalent",
                "status_reason": "Typed Rust Admin Core and CLI route provide the Java user capability with Rust-native structure.",
                "java_options": options,
            }
        )
        operations.append(base)

    status_counts: dict[str, int] = {}
    for operation in operations:
        status = operation["status"]
        status_counts[status] = status_counts.get(status, 0) + 1
    return {
        "schema_version": 1,
        "java_version": "5.5.0",
        "scope": "core-release",
        "counts": {"raw": 96, "excluded": 2, "active": 94},
        "status_counts": dict(sorted(status_counts.items())),
        "status_semantics": {
            "alternative-equivalent": "The Rust-native API and CLI provide the same user capability without Java implementation-shape parity.",
            "placeholder": "The command is reachable but a documented user-visible behavior remains incomplete.",
            "missing": "No usable Rust operation currently provides the Java user capability.",
            "excluded": "The raw Java command is retained only as an approved product-scope exclusion.",
        },
        "operations": operations,
    }


def _refresh_admin_options(java_root: Path, matrix_path: Path) -> dict[str, Any]:
    """Compare the tagged tools sources independently of the core protocol inventory."""
    try:
        matrix = json.loads(matrix_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InventoryError(f"cannot read Admin matrix: {error}") from error
    rows = matrix.get("operations") if isinstance(matrix, dict) else None
    if not isinstance(rows, list) or not rows or not all(
        isinstance(row, dict) and isinstance(row.get("java_command"), str) and isinstance(row.get("java_source"), str)
        for row in rows
    ):
        raise InventoryError("expected an existing Admin operation matrix")
    commands = _admin_operations(java_root)
    sources = {item["command"]: item["source"] for item in commands}
    names = {row.get("java_command") for row in rows}
    if len(commands) != len(sources) or len(names) != len(rows) or names != sources.keys():
        raise InventoryError("Java command set differs from the Admin matrix")
    for row in rows:
        command = row["java_command"]
        source = sources[command]
        # The release tag spells ClusterSendMsgRTCommand with an uppercase L.
        if source.casefold() != row["java_source"].casefold():
            raise InventoryError(f"Java command source changed for {command}")
        row["java_options"] = _command_options(command, _source(java_root, source), source)
        if command == "queryMsgById":
            row["expected_side_effects"] = _admin_side_effect(command)
    return matrix


def _java_option_label(option: dict[str, Any]) -> str:
    names = []
    if option["short"]:
        names.append("-" + option["short"])
    if option["long"]:
        names.append("--" + option["long"])
    return ", ".join(names) + (" VALUE" if option["takes_value"] else "")


def _markdown_cell(value: object) -> str:
    if value is None:
        return "—"
    if isinstance(value, list):
        rendered = "<br>".join(f"`{item}`" for item in value)
    else:
        rendered = str(value)
    return rendered.replace("|", "\\|").replace("\n", " ")


def render_admin_operation_markdown(matrix: dict[str, Any]) -> str:
    counts = matrix["counts"]
    status_counts = matrix["status_counts"]
    lines = [
        "# Java 5.5 Admin operation map",
        "",
        "> Generated by `scripts/generate_java_55_inventory.py`; edit the generator or source mappings, not this file.",
        "",
        "This map records the raw Java `mqadmin` denominator and the RocketMQ-rust 1.0 core surface. "
        "It is an inventory, not a claim that placeholder operations are release-ready.",
        "",
        f"- Raw operations: **{counts['raw']}**",
        f"- BrokerContainer exclusions: **{counts['excluded']}**",
        f"- Core active operations: **{counts['active']}**",
        f"- Known placeholders: **{status_counts.get('placeholder', 0)}**",
        "",
        "## Status model",
        "",
        "- `alternative-equivalent`: a typed Rust Admin Core method and CLI route provide the same user capability.",
        "- `placeholder`: the route exists, but a documented user-visible behavior remains incomplete.",
        "- `missing`: no usable Rust operation currently provides the Java capability.",
        "- `excluded`: the raw Java command is retained only as an approved scope exclusion.",
        "",
        "The default guard validates inventory structure and mappings. "
        "`python scripts/admin_operation_guard.py --require-complete` is the release-completion gate and rejects "
        "both `placeholder` and `missing`.",
        "",
        "## Operation matrix",
        "",
        "The Java options column covers command-specific declarations. `VALUE` marks an argument. "
        "Names omit surrounding whitespace. When Java repeats a short name, the last declaration wins. "
        "See [Rust option differences](#rust-option-differences) before porting a script.",
        "",
        "To compare options with the Apache RocketMQ `rocketmq-all-5.5.0` source tree, set `JAVA_ROOT` "
        "to its root and run the following command. This check leaves the separate protocol inventory unchanged.",
        "",
        "```bash",
        'python3 -B scripts/generate_java_55_inventory.py --java-root "$JAVA_ROOT" --admin-options-only --check',
        "```",
        "",
        "| Java command | Java options | Java request code(s) | Rust CLI | Rust Admin Core method(s) | Handler owner(s) | Status |",
        "|---|---|---|---|---|---|---|",
    ]
    for operation in matrix["operations"]:
        lines.append(
            "| "
            + " | ".join(
                (
                    f"`{operation['java_symbol']}` / `{operation['java_command']}`",
                    _markdown_cell([_java_option_label(option) for option in operation["java_options"]]) or "—",
                    _markdown_cell(operation["java_request_codes"])
                    if operation["java_request_codes"]
                    else "delegated to Java Admin API",
                    _markdown_cell(operation.get("cli_command_id")),
                    _markdown_cell(operation.get("rust_admin_core_methods", [])),
                    _markdown_cell(operation.get("handler_owners", [])),
                    f"`{operation['status']}`",
                )
            )
            + " |"
        )

    lines.extend(
        [
            "",
            "## Rust option differences",
            "",
            "| Command | Java declaration | Rust spelling | Reason |",
            "|---|---|---|---|",
        ]
    )
    for operation in matrix["operations"]:
        for option in operation["java_options"]:
            if "cli_option" in option:
                value = " VALUE" if option.get("cli_takes_value", option["takes_value"]) else ""
                lines.append(
                    f"| `{operation['java_command']}` | `{_java_option_label(option)}` "
                    f"| `{option['cli_option']}{value}` | {option['compatibility_note']} |"
                )
    lines.extend(["", "## Options that send messages during a lookup", ""])
    for operation in matrix["operations"]:
        effects = operation.get("expected_side_effects", {})
        if "option_effects" in effects:
            lines.extend([f"`{operation['java_command']}` — {effects['description']}", ""])
            for effect in effects["option_effects"]:
                lines.append(f"- `{effect['when']}` — {effect['description']}")

    lines.extend(["", "## Known incomplete operations", ""])
    placeholders = [operation for operation in matrix["operations"] if operation["status"] == "placeholder"]
    if placeholders:
        for operation in placeholders:
            lines.append(
                f"- `{operation['cli_command_id']}` — {operation['status_reason']} "
                f"Tracked by the Admin high-risk behavior closure work."
            )
    else:
        lines.append("_None._")

    lines.extend(["", "## Approved exclusions", ""])
    for operation in matrix["operations"]:
        if operation["classification"] == "excluded":
            lines.append(
                f"- `{operation['java_symbol']}` / `{operation['java_command']}` — "
                "BrokerContainer is not part of the RocketMQ-rust 1.0 core release."
            )
    lines.extend(
        [
            "",
            "OpenMessaging does not occur in the Java 5.5 `MQAdminStartup` raw inventory, so it contributes zero "
            "operations and does not reduce the active denominator.",
            "",
        ]
    )
    return "\n".join(lines)


def _config_keys(java_root: Path) -> list[dict[str, Any]]:
    entries = []
    for relative in CONFIG_SOURCES:
        source = _source(java_root, relative)
        owner = _symbol(source, relative)
        for key in _fields(source):
            entries.append(
                {
                    "symbol": f"{owner}.{key}",
                    "key": key,
                    "purpose": "Java configuration property",
                    "source": relative,
                    "classification": "active",
                }
            )
    return sorted(entries, key=lambda item: (item["source"], item["key"]))


def generate_inventory(java_root: Path) -> dict[str, Any]:
    java_root = java_root.resolve()
    inventory = {
        "schema_version": 1,
        "java_version": "5.5.0",
        "inventory_semantics": {
            "raw": "A symbol exists in the Java 5.5 source inventory; this does not claim behavioral coverage.",
            "active": "A user-visible Java route, operation, field, or explicitly required protocol item.",
            "excluded": "An approved product-scope exclusion retained for raw recognition only.",
        },
        "request_codes": _constants(java_root, (REQUEST_CODE,), "request"),
        "response_codes": _constants(java_root, RESPONSE_CODES, "response"),
        "headers": _types(java_root, HEADER_ROOT, "Java remoting header"),
        "bodies": _types(java_root, BODY_ROOT, "Java remoting body"),
        "controller_internal_payloads": _controller_payloads(java_root),
        "proxy_routes": _proxy_routes(java_root),
        "admin_operations": _admin_operations(java_root),
        "config_keys": _config_keys(java_root),
    }
    findings = validate_inventory(inventory)
    if findings:
        raise InventoryError("; ".join(findings))
    return inventory


def validate_inventory(inventory: dict[str, Any]) -> list[str]:
    findings: list[str] = []
    expected_counts = {
        "request_codes": 171,
        "response_codes": 68,
        "headers": 145,
        "bodies": 64,
        "controller_internal_payloads": 5,
        "proxy_routes": 24,
        "admin_operations": 96,
    }
    if inventory.get("schema_version") != 1 or inventory.get("java_version") != "5.5.0":
        findings.append("schema/version mismatch")
    for section, expected in expected_counts.items():
        entries = inventory.get(section)
        if not isinstance(entries, list) or len(entries) != expected:
            findings.append(f"{section} count must be {expected}")
    requests = {item.get("symbol"): item for item in inventory.get("request_codes", [])}
    for symbol in REQUIRED_REQUEST_CODES:
        if not requests.get(symbol, {}).get("required_active"):
            findings.append(f"required request code missing: {symbol}")
    internal_values = {
        item.get("value")
        for item in inventory.get("request_codes", [])
        if item.get("classification") == "controller-internal-not-applicable"
    }
    if internal_values != set(range(1014, 1019)):
        findings.append("Controller-internal request-code set drifted")
    route_codes = {item.get("request_code") for item in inventory.get("proxy_routes", [])}
    if not REQUIRED_PROXY_GAPS.issubset(route_codes):
        findings.append("required Proxy route set is incomplete")
    admin_exclusions = {
        item.get("symbol")
        for item in inventory.get("admin_operations", [])
        if item.get("classification") != "active"
    }
    if admin_exclusions != CONTAINER_COMMANDS:
        findings.append("Admin exclusion set drifted")
    query_headers = [item for item in inventory.get("headers", []) if item.get("symbol") == "QueryMessageRequestHeader"]
    if len(query_headers) != 1 or not {"indexType", "lastKey"}.issubset(query_headers[0].get("fields", [])):
        findings.append("QUERY_MESSAGE indexType/lastKey fields are missing")
    if not isinstance(inventory.get("config_keys"), list) or not inventory["config_keys"]:
        findings.append("configuration key inventory is empty")
    return findings


def _render(inventory: dict[str, Any]) -> str:
    return json.dumps(inventory, indent=2, ensure_ascii=False) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--admin-matrix-output",
        type=Path,
        help="Also generate or check the Java 5.5 to Rust Admin operation matrix.",
    )
    parser.add_argument(
        "--admin-matrix-doc-output",
        type=Path,
        help="Also generate or check the Markdown view of the Admin operation matrix.",
    )
    parser.add_argument(
        "--admin-options-only",
        action="store_true",
        help="Refresh the command options in an existing Admin matrix using only the Java tools sources.",
    )
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true")
    action.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if args.admin_options_only:
        if args.output != DEFAULT_OUTPUT:
            parser.error("--admin-options-only uses --admin-matrix-output instead of --output")
        if args.admin_matrix_output is None:
            args.admin_matrix_output = DEFAULT_ADMIN_MATRIX_OUTPUT
            args.admin_matrix_doc_output = args.admin_matrix_doc_output or DEFAULT_ADMIN_MATRIX_DOC_OUTPUT
    if args.admin_matrix_doc_output is not None and args.admin_matrix_output is None:
        parser.error("--admin-matrix-doc-output requires --admin-matrix-output")

    outputs: list[tuple[Path, str, str]] = []
    java_root = args.java_root.resolve()
    try:
        if args.admin_options_only:
            admin_matrix = _refresh_admin_options(java_root, args.admin_matrix_output)
            rows = admin_matrix["operations"]
            summary = f"admin_operations={len(rows)} admin_options={sum(len(row['java_options']) for row in rows)}"
        else:
            inventory = generate_inventory(java_root)
            outputs.append((args.output, _render(inventory), "inventory differs from fixture"))
            summary = (
                f"requests={len(inventory['request_codes'])} responses={len(inventory['response_codes'])} "
                f"headers={len(inventory['headers'])} bodies={len(inventory['bodies'])} "
                f"proxy_routes={len(inventory['proxy_routes'])} admin_operations={len(inventory['admin_operations'])}"
            )
            if args.admin_matrix_output is not None:
                admin_matrix = generate_admin_operation_matrix(inventory, java_root=java_root)
        if args.admin_matrix_output is not None:
            outputs.append((args.admin_matrix_output, _render(admin_matrix), "Admin matrix differs from fixture"))
        if args.admin_matrix_doc_output is not None:
            outputs.append(
                (args.admin_matrix_doc_output, render_admin_operation_markdown(admin_matrix), "Admin operation map differs")
            )
    except InventoryError as error:
        print(f"JAVA_55_INVENTORY_INPUT_FAILED detail={error}", file=sys.stderr)
        return 1

    if args.check:
        for path, rendered, mismatch in outputs:
            try:
                existing = path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as error:
                print(f"JAVA_55_INVENTORY_CHECK_FAILED detail={error}", file=sys.stderr)
                return 1
            if existing != rendered:
                print(f"JAVA_55_INVENTORY_CHECK_FAILED detail=generated {mismatch}", file=sys.stderr)
                return 1
    elif args.write:
        for path, rendered, _ in outputs:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(rendered, encoding="utf-8", newline="\n")
    else:
        print(outputs[0][1], end="")
    print(f"JAVA_55_INVENTORY_OK {summary}", file=sys.stdout if args.check or args.write else sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
