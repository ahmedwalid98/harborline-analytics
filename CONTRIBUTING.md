# Contributing to Harborline Analytics

## Branch naming

Create a separate branch for each ticket.

Format: `feat/DATA-<n>-<short-description>`

Example: `feat/DATA-8-release-policy`

## Commit messages

All commits follow Conventional Commits.

Format: `type(scope): description (DATA-<n>)`

Supported types:

- `feat`: New functionality.
- `fix`: Bug fixes.
- `refactor`: Code restructuring.
- `perf`: Performance improvements.
- `test`: Test changes.
- `docs`: Documentation changes.
- `build`: Build and dependency changes.
- `ci`: CI/CD changes.
- `chore`: Repository maintenance.

Scopes identify the affected component.

Every commit subject must end with its associated ticket key.

Breaking changes must be marked with `!` or a `BREAKING CHANGE:` footer.

## Pull requests

- Use the commit convention for PR titles.
- Include the ticket, purpose, testing evidence and self-review checklist.
- Review the diff on GitHub.
- Ensure required checks pass before merging.
- Link the PR to the associated ticket.

## CHANGELOG policy

Maintain CHANGELOG.md using the Keep a Changelog format.

Every PR adds a relevant entry under Unreleased.

At release time, move the Unreleased entries into a dated version section and create a new Unreleased section.

## Release policy

Each project ends with a release tag.

- Project 1: v0.1.0
- Project 2: v0.2.0
- Subsequent projects follow the project version sequence.
- Project 8: v1.0.0

Patch versions are used for fixes to released versions.

Create an annotated Git tag and a corresponding GitHub release. Release notes are derived from CHANGELOG.md.

Project 1 will be released as v0.1.0 when the Data Platform Foundation is complete.
