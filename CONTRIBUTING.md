# Contributing to PayFlow

Thanks for your interest in contributing to PayFlow!

PayFlow is an open-source project exploring payment processing, Go backend engineering, and distributed systems.

Contributions of all sizes are welcome — whether you're interested in writing code, improving tests, discussing architecture, or enhancing documentation.

## Areas Where You Can Contribute

Here are some areas where we'd love community involvement.

### 1. Payment Processing
- Improve payment validation and error handling.
- Explore payment state transitions.
- Add test scenarios for duplicate and concurrent requests.
- Discuss payment lifecycle design.

### 2. Event-Driven Architecture
- Improve transactional outbox processing.
- Explore retry and failure-handling strategies.
- Improve consumer reliability.
- Investigate duplicate event handling and recovery.

### 3. Go Backend Engineering
- Improve code quality and maintainability.
- Explore concurrency patterns.
- Review service and repository design.
- Suggest improvements to application architecture.

### 4. Testing and Performance
- Expand unit and integration tests.
- Add concurrency test scenarios.
- Improve k6 load-testing coverage.
- Identify performance bottlenecks.

### 5. Observability and Infrastructure
- Improve Prometheus metrics.
- Explore logging and tracing.
- Improve Docker and Kubernetes configurations.
- Discuss scaling and reliability strategies.

### 6. Documentation
- Improve setup instructions.
- Add architecture explanations and diagrams.
- Document API usage and examples.
- Share technical findings and design decisions.

These are suggested contribution areas, not a list of confirmed outstanding bugs. Check existing GitHub issues before starting work.

## Getting Started

1. Fork the repository.
2. Clone your fork locally.
3. Follow the setup instructions in [README.md](README.md).
4. Create a branch for your changes.

```bash
git checkout -b feature/your-change
```

## Making Changes

- Keep changes focused and easy to review.
- Follow existing Go conventions and project structure.
- Add or update tests when changing behaviour.
- Avoid committing secrets or local environment files.
- Update documentation when necessary.

## Before Submitting a Pull Request

Run the test suite:

```bash
go test ./...
```

Please include:
- A short description of the change.
- The reason for the change.
- Relevant test results.

For substantial changes, open an issue first so we can discuss the approach.

## Collaboration

PayFlow is a collaborative engineering initiative.

Respectful technical discussions, constructive feedback, experimentation, and knowledge sharing are encouraged.

You don't need to be an expert in every technology used by PayFlow. If you're interested in learning and building together, you're welcome!

Thanks for being part of PayFlow!