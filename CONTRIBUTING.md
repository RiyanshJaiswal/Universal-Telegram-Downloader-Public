# Contributing

Thank you for contributing. Please open an issue before substantial changes, describe the problem and proposed approach, and keep pull requests focused.

## Development and validation

Follow the local development instructions in README.md (Python 3.12+, FFmpeg, Node.js and the project's Python dependencies). Use a separate development bot and test data. Never use production credentials or private user media.

Run `python -m compileall -q .` and `python -m unittest discover -s tests -v` before submitting a change. Add regression tests for bug fixes. For media tests use synthetic fixtures or material that you have permission to use. Do not submit credentials, cookies, personal data or logs containing signed URLs.

Explain how you tested the change, and disclose any third-party code and its license. Changes involving authorization, scheduling, retention or deployment must include relevant safety and regression tests. Do not add functionality that bypasses access controls, paywalls, DRM, consent requirements or privacy settings.

The maintainer reviews pull requests. Merging into `main` starts the test, GHCR publishing, and guarded Oracle deployment workflow when configured; review production impact before merging. A passing test suite alone does not replace that review.
