## Examples for newcomer tasks

- **Tracing parameter:** distinguish skipping a parameter in `#[instrument(skip(...))]` from ignoring that parameter at runtime. For `deadline`, preserve shutdown timeout enforcement. Do not add blanket lint suppression or a `Debug` implementation unless requested.
- **Configuration default:** inspect both `Default` and Serde defaults, explicit overrides, shipped examples, tests, and documentation. Changing a code default does not automatically authorize changing explicit production values. Describe security or compatibility implications when they are part of the proposed change.
- **Header additions:** use the repository's accepted header with a plain license URL. Compile-test fixtures can require diagnostic snapshot line updates; document those updates and inspect the actual harness rather than assuming they are generated files or automatically unsuitable for newcomers.
