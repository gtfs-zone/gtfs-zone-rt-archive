# Contributing to gtfs-zone-rt-archive

<!-- project-files:start -->
This Project welcomes contributions, suggestions, and feedback. All
contributions, suggestions, and feedback you submitted are accepted under the
[Project's license](./LICENSE.txt). You represent that if you do not own
copyright in the code that you have the authority to submit it under the
[Project's license](./LICENSE.txt). All feedback, suggestions, or contributions
are not confidential.

## Becoming a maintainer

Maintainers review and merge pull requests and decide on the direction of the
Project, as described in the [Governance document](./GOVERNANCE.md). Anyone
who contributes regularly through pull requests and shares the goal of simple,
reliable tools for transit operators can ask to become one, by opening an
issue or by writing to a maintainer listed in
[MAINTAINERS.md](./MAINTAINERS.md). The current maintainers decide by
consensus, and the new maintainer adds their name to MAINTAINERS.md in a pull
request.

Based on [GitHub's Minimum Viable Governance (MVG)](https://github.com/github/MVG).
Licensed under the [CC-BY 4.0 License](https://creativecommons.org/licenses/by/4.0/).
<!-- project-files:end -->

## Commit Message Guidelines

This project uses [Conventional Commits](https://www.conventionalcommits.org/), enforced by the commit-msg hook. Use `cz commit` ([Commitizen](https://commitizen-tools.github.io/commitizen/), `uv tool install commitizen`) or plain `git commit` with a valid message:

```
<type>(<scope>): <subject>
```

Types: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, `revert`. Add `!` after the type or `BREAKING CHANGE:` in the body for a major bump.

## Development Workflow

1. Create a feature branch from `main`
2. Make your changes
3. Commit with a conventional message
4. Push your branch and create a pull request

## Git Hooks

Hooks are defined in `.pre-commit-config.yaml` and run by [prek](https://github.com/j178/prek). Install them once per clone:

```bash
uv tool install prek
prek install
```

- **pre-commit**: Runs `scripts/check.sh`
- **commit-msg**: Validates commit message format using commitizen

## Releases

On `main`:

```bash
cz bump
git push --follow-tags origin main
```

The `v*` tag triggers `.github/workflows/build.yml`, which pushes
`ghcr.io/gtfs-zone/gtfs-zone-rt-archive` and writes its digest into
gtfs-zone-infra `gtfs/kustomization.yaml`, which ArgoCD rolls out.
