# Contributing to PayFlow

Thanks for your interest in contributing to PayFlow!

PayFlow is an open-source project exploring payment processing, Go backend engineering, and distributed systems. Contributions of all sizes are welcome — from bug fixes and tests to architecture discussions and documentation improvements.

## Getting started

1. Fork the repository.
2. Clone your fork locally.
3. Follow the setup instructions in [README.md](README.md).
4. Create a branch for your change.

```bash
git checkout -b feature/your-change
```

## Making changes

A few guidelines to help keep the project maintainable:

- Keep changes focused and easy to review.
- Follow existing Go conventions and project structure.
- Prefer clear, straightforward implementations.
- Add or update tests when changing behaviour.
- Avoid committing secrets, local environment files, or generated artifacts.
- Update documentation when your changes affect setup or usage.

## Before submitting a pull request

Run the test suite:

```bash
go test ./...
```

Please include:

- A short description of the change.
- The reason for the change.
- Any relevant test results.
- Screenshots or logs when they help explain the change.

## Issues and discussions

Feel free to open an issue to:

- Report a bug.
- Suggest an improvement.
- Discuss an architectural decision.
- Propose a new feature.

For substantial changes, opening an issue first is encouraged so we can discuss the approach before implementation.

## A note on collaboration

PayFlow is a collaborative learning and engineering project. Respectful technical discussions, constructive feedback, and knowledge sharing are encouraged.

Thanks for helping make PayFlow better!
