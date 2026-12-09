// Copyright 2023 The RocketMQ Rust Authors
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

use crate::hook::check_forbidden_context::CheckForbiddenContext;

/// Hook for checking forbidden message sending operations.
///
/// This trait allows custom validation logic to be executed before messages are sent.
/// Implementations can inspect the message context and reject operations that violate
/// business rules or security policies.
///
/// All implementations must be `Send + Sync` to support concurrent message sending
/// in multi-threaded producer environments.
///
/// # Examples
///
/// ```
/// use rocketmq_client_rust::{CheckForbiddenContext, CheckForbiddenHook, ClientResult};
/// use rocketmq_error::{Error, AUTH_PERMISSION_DENIED};
///
/// struct RegionValidator;
///
/// impl CheckForbiddenHook for RegionValidator {
///     fn hook_name(&self) -> &'static str {
///         "RegionValidator"
///     }
///
///     fn check_forbidden(&self, context: &CheckForbiddenContext<'_>) -> ClientResult<()> {
///         if context
///             .broker_addr
///             .as_ref()
///             .is_some_and(|addr| addr.as_str().contains("forbidden-region"))
///         {
///             return Err(Error::new(&AUTH_PERMISSION_DENIED).into());
///         }
///         Ok(())
///     }
/// }
///
/// let hook = RegionValidator;
/// let allowed = CheckForbiddenContext::new().with_broker_addr("west.example:10911");
/// let denied = CheckForbiddenContext::new().with_broker_addr("forbidden-region.example:10911");
/// assert!(hook.check_forbidden(&allowed).is_ok());
/// let error = hook.check_forbidden(&denied).unwrap_err();
/// assert!(error.is(&AUTH_PERMISSION_DENIED));
/// ```
pub trait CheckForbiddenHook: Send + Sync {
    /// Returns the unique name of this hook.
    ///
    /// The name is used for logging and diagnostic purposes.
    fn hook_name(&self) -> &'static str;

    /// Validates whether a message send operation should be allowed.
    ///
    /// # Errors
    ///
    /// Returns an error if the operation should be rejected based on the context.
    fn check_forbidden(&self, context: &CheckForbiddenContext<'_>) -> crate::ClientResult<()>;
}
