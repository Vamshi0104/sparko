# Engineering guidelines

- Check local instructions and the working tree before editing. Preserve unrelated work.
- Keep private inputs, local evidence, credentials and environment files out of Git and distributions.
- Use synthetic fixtures. Reproduce defects with a failing test before fixing them.
- Verify Spark behavior on a real, explicitly selected local runtime. Compare with an equivalent baseline and report untested configurations.
- Run the applicable checks and record commands, failures and limitations. Do not publish or deploy without authorization.
