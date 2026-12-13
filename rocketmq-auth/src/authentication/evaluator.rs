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

//! Authentication evaluator - facade for authentication logic.
//!
//! This module provides the `AuthenticationEvaluator` which acts as the main entry point
//! for authentication evaluation, coordinating authentication strategies.

use crate::authentication::strategy::AuthenticationStrategy;
use crate::authorization::context::authentication_context::AuthenticationContext;
use crate::AuthServiceResult;

/// Authentication evaluator - main entry point for authentication.
///
/// This struct acts as a facade, delegating authentication evaluation
/// to the configured authentication strategy.
///
/// # Design
///
/// - **Facade Pattern**: Simplifies authentication API for clients
/// - **Strategy Pattern**: Delegates to pluggable authentication strategies
/// - **Thread-safe**: Can be safely shared across threads
///
/// # Example
///
/// ```rust,no_run
/// use rocketmq_auth::{
///     AuthenticationEvaluator, AuthenticationStrategy, AuthServiceResult, DefaultAuthenticationContext,
/// };
///
/// async fn check<S: AuthenticationStrategy>(
///     strategy: S,
///     context: &DefaultAuthenticationContext,
/// ) -> AuthServiceResult<()> {
///     let evaluator = AuthenticationEvaluator::new(strategy);
///     evaluator.evaluate(context).await?;
///     Ok(())
/// }
/// ```
pub struct AuthenticationEvaluator<S>
where
    S: AuthenticationStrategy,
{
    authentication_strategy: S,
}

impl<S> AuthenticationEvaluator<S>
where
    S: AuthenticationStrategy,
{
    /// Create a new authentication evaluator with the given strategy.
    ///
    /// # Arguments
    ///
    /// * `authentication_strategy` - The authentication strategy to use
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let strategy = StatelessAuthenticationStrategy::new(config, provider);
    /// let evaluator = AuthenticationEvaluator::new(strategy);
    /// ```
    pub fn new(authentication_strategy: S) -> Self {
        Self {
            authentication_strategy,
        }
    }

    /// Evaluate authentication for the given context.
    ///
    /// This method delegates to the underlying authentication strategy.
    /// Returns `Ok(())` if authentication succeeds, or an `AuthServiceError` if it fails.
    ///
    /// # Arguments
    ///
    /// * `context` - The authentication context containing request information
    ///
    /// # Returns
    ///
    /// * `Ok(())` - Authentication succeeded
    /// * `Err(AuthServiceError)` - Authentication failed with a specific error
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use rocketmq_auth::{
    ///     AuthenticationEvaluator, AuthenticationStrategy, AuthServiceResult, DefaultAuthenticationContext,
    /// };
    ///
    /// async fn check<S: AuthenticationStrategy>(
    ///     evaluator: &AuthenticationEvaluator<S>,
    ///     context: &DefaultAuthenticationContext,
    /// ) -> AuthServiceResult<()> {
    ///     evaluator.evaluate(context).await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn evaluate(&self, context: &dyn AuthenticationContext) -> AuthServiceResult<()> {
        self.authentication_strategy.authenticate(context).await
    }

    /// Get a reference to the underlying authentication strategy.
    pub fn strategy(&self) -> &S {
        &self.authentication_strategy
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authentication::context::default_authentication_context::DefaultAuthenticationContext;
    use crate::authentication::strategy::allow_all::AllowAllAuthenticationStrategy;

    struct TestStrategy {
        should_succeed: bool,
    }

    impl AuthenticationStrategy for TestStrategy {
        fn authenticate<'a>(
            &'a self,
            _context: &'a dyn AuthenticationContext,
        ) -> crate::authentication::strategy::AuthenticationFuture<'a> {
            Box::pin(async move {
                if self.should_succeed {
                    Ok(())
                } else {
                    Err(crate::AuthServiceError::new(
                        crate::AuthOperation::Authenticate,
                        crate::AuthFailureKind::Unauthenticated,
                    ))
                }
            })
        }
    }

    #[test]
    fn test_evaluator_creation() {
        let strategy = AllowAllAuthenticationStrategy;
        let evaluator = AuthenticationEvaluator::new(strategy);

        assert!(std::ptr::eq(&evaluator.authentication_strategy, evaluator.strategy()));
    }

    #[tokio::test]
    async fn test_evaluate_success() {
        let strategy = TestStrategy { should_succeed: true };
        let evaluator = AuthenticationEvaluator::new(strategy);
        let context = DefaultAuthenticationContext::new();

        let result = evaluator.evaluate(&context).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_evaluate_failure() {
        let strategy = TestStrategy { should_succeed: false };
        let evaluator = AuthenticationEvaluator::new(strategy);
        let context = DefaultAuthenticationContext::new();

        let result = evaluator.evaluate(&context).await;
        assert!(result.is_err());

        let error = result.expect_err("authentication must fail");
        assert_eq!(error.operation(), crate::AuthOperation::Authenticate);
        assert_eq!(error.kind(), crate::AuthFailureKind::Unauthenticated);
    }

    #[tokio::test]
    async fn test_evaluate_with_allow_all_strategy() {
        let strategy = AllowAllAuthenticationStrategy;
        let evaluator = AuthenticationEvaluator::new(strategy);
        let context = DefaultAuthenticationContext::new();

        let result = evaluator.evaluate(&context).await;
        assert!(result.is_ok());
    }
}
