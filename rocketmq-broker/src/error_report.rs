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

//! What an error report shows for the errors of the Broker.

use std::error::Error as StdError;

use rocketmq_error::register_error_recognizer;
use rocketmq_error::ErrorRecognizer;
use rocketmq_error::RecognizedError;

use crate::config::config_manager::MetadataLoadError;
use crate::config::error::BrokerConfigError;
use crate::lifecycle::BrokerStartupError;

/// Registers the error types of the Broker and its libraries for the [`ErrorReport`](rocketmq_error::ErrorReport)s of
/// this process.
///
/// A service calls it once, before it logs. Further calls have no effect.
pub fn register_error_recognizers() {
    let recognizers: [ErrorRecognizer; 7] = [
        recognize_error,
        rocketmq_runtime::recognize_error,
        rocketmq_transport::api::recognize_error,
        rocketmq_security_api::recognize_error,
        rocketmq_auth::recognize_error,
        rocketmq_observability::recognize_error,
        rocketmq_store_api::recognize_error,
    ];
    recognizers.into_iter().for_each(register_error_recognizer);
}

fn recognize_error<'a>(error: &'a (dyn StdError + 'static)) -> Option<RecognizedError<'a>> {
    if let Some(error) = error.downcast_ref::<BrokerStartupError>() {
        return Some(RecognizedError::Canonical(error.canonical()));
    }
    if let Some(error) = error.downcast_ref::<MetadataLoadError>() {
        return Some(RecognizedError::Described(describe_metadata_error(error).into()));
    }
    let error = error.downcast_ref::<BrokerConfigError>()?;
    Some(RecognizedError::Described(describe_config_error(error).into()))
}

fn describe_metadata_error(error: &MetadataLoadError) -> String {
    match error {
        MetadataLoadError::NoUsableCopy { path, .. } => {
            format!("metadata file {} and its backup cannot be used", path.display())
        }
        MetadataLoadError::SetAside { path, .. } => {
            format!("damaged metadata file {} cannot be renamed", path.display())
        }
        MetadataLoadError::Database(_) | MetadataLoadError::Rejected { .. } => error.to_string(),
    }
}

/// Describes a configuration error without the values that the configuration contains.
fn describe_config_error(error: &BrokerConfigError) -> String {
    match error {
        BrokerConfigError::Load { path, .. } => {
            format!("broker configuration {} cannot be loaded", path.display())
        }
        BrokerConfigError::Invalid { section, field, .. } => format!("invalid {section} configuration `{field}`"),
        BrokerConfigError::InvalidProperty { key, expected, .. } => {
            format!("broker configuration `{key}` expects {expected}")
        }
        BrokerConfigError::RuntimeCoordination { .. } => "runtime configuration coordination failed".to_owned(),
        BrokerConfigError::Runtime { .. }
        | BrokerConfigError::Contract { .. }
        | BrokerConfigError::RestartRequired { .. }
        | BrokerConfigError::UnsupportedKeys { .. }
        | BrokerConfigError::GenerationConflict { .. }
        | BrokerConfigError::GenerationExhausted
        | BrokerConfigError::RuntimeProjectionUnavailable { .. } => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rocketmq_error::ErrorReport;
    use rocketmq_store_api::StoreComponent;
    use rocketmq_store_api::StoreError;
    use rocketmq_store_api::StoreOperation;

    use super::*;
    use crate::config::error::ConfigSection;

    const SECRET: &str = "BROKER_REPORT_CANARY";

    fn report(error: &(dyn StdError + 'static)) -> String {
        register_error_recognizers();
        let text = ErrorReport::new(error).to_string();
        assert!(!text.contains(SECRET), "{text}");
        text
    }

    fn position(text: &str, part: &str) -> usize {
        let position = text.find(part);
        position.unwrap_or_else(|| panic!("{part:?} is not in {text:?}"))
    }

    #[test]
    fn a_report_shows_the_code_of_every_wrapper_once() {
        let source = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        let store = StoreError::new(&rocketmq_error::STORAGE_IO_FAILED, StoreOperation::Append)
            .in_component(StoreComponent::CommitLog)
            .with_source(source);
        let startup = BrokerStartupError::component_start("message-store", store);

        let text = report(&startup);

        assert!(text.starts_with("core.service.failed: "), "{text}");
        assert!(position(&text, "operation=broker_component_start") < position(&text, " <- storage.io.failed: "));
        assert_eq!(text.matches("storage.io.failed").count(), 1, "{text}");
        assert!(text.ends_with(" <- I/O error: PermissionDenied"), "{text}");
    }

    #[test]
    fn a_configuration_error_shows_the_key_and_not_the_value() {
        let invalid = BrokerConfigError::InvalidProperty {
            key: "brokerId".to_owned(),
            value: SECRET.to_owned(),
            expected: "an integer",
        };
        assert_eq!(report(&invalid), "broker configuration `brokerId` expects an integer");

        let invalid = BrokerConfigError::invalid(ConfigSection::Security, "accessKey", SECRET);
        assert_eq!(report(&invalid), "invalid security configuration `accessKey`");

        let source = config::ConfigError::Message(format!("invalid value {SECRET}"));
        let load = BrokerConfigError::Load {
            path: PathBuf::from("broker.toml"),
            source: Box::new(source),
        };
        assert_eq!(
            report(&load),
            "broker configuration broker.toml cannot be loaded <- configuration processing failed"
        );
    }
}
