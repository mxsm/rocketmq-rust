// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Share the request envelope across all commands. Only a single command's
//! parameters are returned in the window's command discovery replies.

use std::borrow::Cow;
use std::collections::BTreeMap;

use schemars::{json_schema, JsonSchema, Schema, SchemaGenerator};
use serde_json::{json, Map, Value};

use super::{ProposalCommand, ProposalParams, ProposeChange, TopicProposalParams};
use crate::{RequestKey, SessionId};

impl JsonSchema for ProposeChange {
    fn schema_name() -> Cow<'static, str> {
        "ProposeChange".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let variants: Vec<_> = ProposalCommand::ALL
            .iter()
            .map(|&command| {
                let params = match command {
                    ProposalCommand::TopicUpdate => generator.subschema_for::<TopicProposalParams>(),
                    _ => command.schema(),
                };
                json!({"properties":{"command":{"const":command.as_str()},"params":params}})
            })
            .collect();
        json_schema!({
            "type":"object",
            "additionalProperties":false,
            "properties":{
                "session_id": generator.subschema_for::<SessionId>(),
                "request_key": generator.subschema_for::<RequestKey>(),
                "command": generator.subschema_for::<ProposalCommand>(),
                "params":{"type":"object"},
                "reason":{"type":"string","description":"Plain text for the operator. Omit confidential information.",
                    "minLength":1,"maxLength":512,"pattern":r"\S"}
            },
            "required":["session_id","request_key","command","params","reason"],
            "oneOf":variants
        })
    }
}

// All execution tools share this output schema. List each public field only
// once. The receipt decoder also enforces membership in the exact command.
impl JsonSchema for ProposalParams {
    fn schema_name() -> Cow<'static, str> {
        "ProposalParams".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        let mut fields: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
        for command in ProposalCommand::ALL {
            for &(name, kind) in command.spec() {
                let schemas = fields.entry(name).or_default();
                let schema = kind.schema();
                if !schemas.contains(&schema) {
                    schemas.push(schema);
                }
            }
        }
        let properties: Map<String, Value> = fields
            .into_iter()
            .map(|(key, values)| {
                let schema = match values.as_slice() {
                    [value] => value.clone(),
                    _ => json!({"anyOf":values}),
                };
                (key.to_owned(), schema)
            })
            .collect();
        json_schema!({"type":"object","properties":properties,"additionalProperties":false})
    }
}
