# Changelog

## Unreleased

- Start named remote worktrees with `glia start --worktree NAME`, without creating a local branch or directory. `--check` validates the start and reports JSON.
- Pull remote worktrees with `glia fetch NAME`; bring them home with `glia back NAME` into a reserved sibling worktree, preserving uncommitted changes.
- Resolve running worktree names within their origin repository and list them with `glia list --json --here`.

- Continued sessions use a configured Soma route instead of attempting local provider authentication. Unmapped session models fall back to the configured sandbox model, and interactive starts honor the selected model.
- Git bundles and session archives download in bounded, verified chunks instead of one unverified command output. Corrupted or truncated transfers fail before local import.
