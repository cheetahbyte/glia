# Changelog

## Unreleased

- The control broker preserves Axon's error `reason`, including why a question was closed when a retry returns `stale_question`. Errors without a reason stay unchanged.

- `glia rpc` accepts a model named the way Soma names it, such as `chatgpt/gpt-6.1-sol`, when the sandbox's axon is connected to Soma through `connection.json`. Since the sandbox model follows the local Soma default, every connection was refused with "has no Soma route" for a provider that `providers` in the config does not map.
- A control broker that fails to start says why. Its start runs detached, and its errors went nowhere.

- `glia rescue delegate --instruction <text>` sends the owner's instruction to Crumble with the hand-over, so the bot knows what to do. Without it the request is unchanged. The flag is ignored with `--socket`.
- The control broker starts in a detached session instead of in the background of the connecting one, and `glia rpc` removes the socket of a broker that is gone, as after a stopped sandbox.
- The broker no longer exits when it cannot reach Crumble. It retries the tunnel, also after it drops.
- `glia rescue delegate` and `take-control` answer Crumble's first epoch refusal with the epoch it reports. A task's first hand-over was always refused before.
- `glia rescue connect <url>` accepts a URL that names the default port.
- A task registered with Rescue now works under the control broker from its first connection, so it can be handed to a bot without restarting anything. The broker saves the work after every operation axon finishes, whether a client is attached or not; before, a save ran only when `axon rpc` exited. A sandbox without glia, and a task without Rescue, connect directly as before.
- `glia rpc` speaks `axon rpc` to its client when a control broker runs in the sandbox, so axon can connect to a task a bot may take over. Before, the client got the broker's own protocol and its `hello` was refused. See Rescue in the README for the three additions.
- A task started while rescue is connected gets glia in its sandbox, which the control broker for delegating and taking control needs. It was never uploaded before, so the broker could not start there.
- `glia rescue connect <url>` connects through the browser: confirm in Crumble's Rescue settings and glia receives its token on a local listener. Pasting a token still works.
- `glia rescue bots` lists the account's bots. `glia rescue status`, `bots`, and `delegate` take `--json`.
- `glia rescue delegate` and `take-control` use Crumble's routes for the connection token. The earlier routes refused that token.

- Start named remote worktrees with `glia start --worktree NAME`, without creating a local branch or directory. `--check` validates the start and reports JSON.
- Pull remote worktrees with `glia fetch NAME`; bring them home with `glia back NAME` into a reserved sibling worktree, preserving uncommitted changes.
- Resolve running worktree names within their origin repository and list them with `glia list --json --here`.

- Continued sessions use a configured Soma route instead of attempting local provider authentication. Unmapped session models fall back to the configured sandbox model, and interactive starts honor the selected model.
- Git bundles and session archives download in bounded, verified chunks instead of one unverified command output. Corrupted or truncated transfers fail before local import.
