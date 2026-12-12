# glia

Glia runs [axon](https://github.com/cheetahbyte/axon) in a Railway sandbox next to your [soma](https://github.com/cheetahbyte/soma) server. The sandbox gets a copy of your repository and a soma token, and no provider login.

This is a proof of concept. It wraps the `railway` command, which must be installed and logged in.

## Set up

Create `~/.glia/config.json`:

```json
{
  "project": "<Railway project ID of your soma service>",
  "environment": "production",
  "somaService": "<name of your soma service>",
  "axonRepo": "<path to the axon repository>",
  "providers": { "openai": "chatgpt" },
  "model": "openai/gpt-6.1-sol",
  "idleMinutes": 60
}
```

`providers` maps each provider name axon uses in the sandbox to a provider on your soma server. A continued session keeps its model when that provider has a route. Otherwise, glia uses `model` and reports the switch. `--model` overrides both choices. Glia checks that the selected provider has a route before creating a sandbox.

The first sandbox launch explicitly selects that model, including interactive and resumed sessions. Later attachments preserve the sandbox session's model when it has a route. Generated provider settings take precedence over copied home files.

`home` lists files and folders in your home directory that the sandbox's axon should also have, such as instruction files, hooks and skills: `"home": [".axon/AGENTS.md", ".axon/hooks.json", ".agents"]`. The default is `.axon/AGENTS.md`. Every command axon runs in the sandbox can read them.

`idleMinutes` is how long Railway keeps an idle sandbox before it destroys it, along with any work you haven't fetched. The default, 120, is the longest Railway allows.

Install the command:

```sh
go install github.com/cheetahbyte/glia@latest
```

`glia update` installs the latest commit of the default branch with `go install` and replaces the running binary. It needs Go. `glia version` prints the commit the binary was built from.

A repository can add a `.glia.json` at its root. Every key is optional:

```json
{
  "setup": "bun install",
  "copy": [".env.local"],
  "ports": ["3000"]
}
```

| Key | Meaning |
| --- | --- |
| `setup` | A shell command run in the sandbox's copy of the repository before axon starts. If it fails, the task stops and the sandbox is kept. Without the key, glia picks one from the lock files at the root: `bun install`, `pnpm install`, `yarn install`, `npm ci`, `uv sync`, and the Go version of `go.mod`. `""` runs nothing. |
| `copy` | Files and folders that git ignores but the work needs, relative to the repository root. They are copied into the sandbox, where every command axon runs can read them. |
| `ports` | The ports `glia preview` forwards when you name none. |

## Use from axon

| In axon | What happens |
| --- | --- |
| `/remote:<name> [prompt]` | Starts or reconnects to a named remote worktree with a fresh session. The local session stays open. |
| `/local:<name>` | Brings a remote worktree home to its reserved local path. |
| `/remote` | The session moves into a sandbox, and the sandbox's axon opens in the same terminal. Its status line starts with `remote <task>`. |
| `/remote <prompt>` | The session moves into a sandbox and axon works on the prompt there without a terminal. Glia shows each step as it happens. If you stay until it finishes, the work comes home as with `/local`. Ctrl+C stops the watching, not the work: you can close the machine, and `glia watch` or `glia back` picks it up later. |
| `/local` or `/quit`, inside the sandbox | The sandbox's changes land in your working tree, uncommitted. The sandbox is destroyed, and axon opens on your machine on the same session. |
| `/detach` or closing the terminal, inside the sandbox | You leave; axon keeps running in the sandbox, also in the middle of a run. `/remote` in a local axon in that directory returns to it. |

If the changes don't fit your working tree any more, the sandbox is kept and glia tells you to merge branch `glia/<id>` instead.

## Use from the shell

Run these in the repository you want to work on.

| Command | What it does |
| --- | --- |
| `glia start "<prompt>"` | Copies the repository, including uncommitted and untracked files, into a new sandbox and lets axon work on the prompt without you. |
| `glia start` | Copies the repository and opens axon in the sandbox. |
| `glia start --no-attach --json` | Copies the repository without running a prompt or opening axon. After setup, stdout contains only the task ID as JSON, such as `{"id":"0612-123456"}`. Progress goes to stderr. |
| `glia rpc --broker ID` | Starts or reconnects to the sandbox broker over standard input and output. Replace `ID` with the task ID. Rescue is optional. |
| `glia start --worktree NAME` | Starts a named remote worktree without creating a local branch or directory. An optional prompt runs unattended. |
| `glia start --worktree NAME --check` | Checks the name and reserved path without starting anything. Prints JSON with `branch`, `path`, and `running`. |
| `glia start -c ["<prompt>"]` | The same, but continues this directory's latest axon session, so the sandbox knows the conversation so far. Quit the local axon first. `--session <id>` picks another session. |
| `glia status` | Shows what the task is doing and what it changed. |
| `glia watch` | Follows a task that works on a prompt until it finishes. Ctrl+C stops the watching, not the work. |
| `glia attach` | Opens axon in the sandbox. Closing the terminal leaves it running; `glia attach` again returns to it. |
| `glia preview [port]` | Forwards sandbox ports to this machine until you press Ctrl+C. |
| `glia fetch` | Pulls work and sessions without checking anything out. Moved sessions land on `glia/<id>`; remote worktrees update their named branch. |
| `glia apply` | Fetches, then puts the sandbox's changes into your working tree, uncommitted. |
| `glia back` | Applies moved-session changes or creates the named local worktree, then destroys the sandbox and resumes axon. Refuses while axon is working or open. |
| `glia remote` | What `/remote` runs. |
| `glia stop` | Fetches, then destroys the sandbox. `--discard` skips the fetch. |
| `glia list` | Lists running tasks; `--all` includes stopped ones. `--json` prints task records; `--here` selects remote worktrees of this origin repository. |

`start` also takes `--name <id>` and `--model <provider/model>`. The other commands take a task ID and default to the newest running task of the directory you are in.

`fetch`, `back`, `rpc`, `status`, `stop`, `watch`, and `preview` also accept a running worktree name from the current origin repository. Exact task IDs take precedence.

## Remote worktrees

Replace `NAME` with a literal branch name, such as `frontend` or `feat/frontend`. A remote worktree starts from your checkout's `HEAD`, without uncommitted or untracked files, and carries no local session. An existing branch starts from its tip instead. If that branch is checked out anywhere, glia refuses and names the worktree where you can run `/remote`.

The origin is the main worktree root, even when you start from a linked worktree. The reserved path is the origin path followed by `-NAME`, with each `/` in the name replaced by `-`. No local branch or directory is created at start. An existing reserved path prevents starting. Starting the same running name in the same origin reports the existing task and ignores the prompt.

`glia fetch NAME` moves the branch to the sandbox's committed `HEAD`. Uncommitted sandbox changes stay at `refs/glia/<id>/result`. If the local branch diverged or is checked out, glia leaves it alone and reports the result ref.

`glia back NAME` pulls, creates the worktree at the reserved path, and applies the remaining changes there, uncommitted. It then destroys the sandbox and resumes its session. If the path exists or the branch cannot move to the sandbox's `HEAD`, the sandbox is kept. `glia apply` refuses remote worktrees; use `glia back` instead.

While connected through axon, Ctrl+E and `/detach` pull and detach without destroying a remote worktree. `/local` comes home. These behaviors do not change moved sessions.

## Rescue

Rescue links glia to a Crumble account, so that Crumble keeps a copy of finished tasks and a Crumble bot can take over a running one.

| Command | What it does |
| --- | --- |
| `glia rescue connect <url>` | Opens Crumble's Rescue settings in your browser. After you confirm there, glia receives a connection token for this computer, checks it, and saves it to `~/.glia/rescue.json`. The connection is listed in Crumble under this computer's host name. |
| `glia rescue connect <url> <token>` | The same with a token you issued and copied in Crumble, for a machine without a browser. |
| `glia rescue status` | Says whether rescue is connected, and to which server. `--json` prints `{"connected":…,"url":…}`. |
| `glia rescue disconnect` | Forgets the connection on this computer. Revoke it in Crumble to end it there. |
| `glia rescue bots` | Lists the account's bots. `--json` prints an array of `{"id":…,"name":…,"enabled":…}`. |
| `glia rescue watch <task>` | Shows who drives a task and what it is doing. |
| `glia rescue delegate <task> --bot <id> [--instruction <text>]` | Hands control of a running task to a bot. `--instruction` tells the bot what to do; Crumble posts it to the bot (ignored with `--socket`). `--json` prints `{"driver":"bot","botId":…,"epoch":…}`. |
| `glia rescue take-control <task>` | Takes control back. |

`glia rpc`, which axon uses to work in a sandbox, speaks plain `axon rpc` whether or not a control broker runs there. With a broker it adds three things: the `hello` result names the `driver` (`user` or `bot`), a `control_changed` notification reports a new one, and the request `take_control` makes the caller the driver. A request that changes anything fails with `not_driver` while someone else drives. A task registered with Rescue runs under the broker from its first connection, as long as its sandbox has glia; other tasks run `axon rpc` directly unless you specify `--broker` or a broker already runs there. The broker is started in a detached session, so it and the agent outlive your connection. It keeps a tunnel to Crumble open and reconnects when it drops; a Crumble that cannot be reached does not stop the task, only the hand-over to a bot. Under the broker, axon keeps running when you disconnect, and the work is saved to Soma and Crumble after every operation axon finishes, with or without a client attached. `glia rpc --broker` forces the broker.

A task can be handed to a bot only when it was started while rescue was connected: `glia start` then puts glia into the sandbox as well. It builds that copy from the commit your glia was installed from, so glia must come from a pushed commit, as `go install github.com/cheetahbyte/glia@latest` gives. If the build fails, a regular start warns you and continues.

For axon's **Run on** panel, `glia start --no-attach --json` requires the sandbox copy of glia even without Rescue. If the build fails, the command fails instead of returning an unusable task ID. For an unpublished build, set `GLIA_SANDBOX_BINARY` to the absolute path of a matching Linux amd64 glia executable.

## How it works

- `start` stores your working tree as a commit under `refs/glia/<id>/base`. Your branch, index and files stay as they are.
- The sandbox holds the repository at the same path as on your machine, so a continued axon session finds its files.
- The sandbox's axon gets the look of your `settings.json`, and the check approvals of the repository from your `state.json`, so project checks run there too.
- The sandbox joins the private network of your soma service. Railway fills in the token and the address by reference, so glia never reads them.
- `fetch` stores the sandbox's working tree, committed or not, under `refs/glia/<id>/result` and moves branch `glia/<id>` to it.
- Git bundles and session archives download in bounded chunks. Glia verifies their lengths and SHA-256 checksums before importing them. Damaged transfers fail without accepting partial data.
- `apply` applies the difference between the two to your working tree. It refuses when the changes don't fit, and you merge the branch instead.
- A session that came back replaces your local copy only when it continues it unchanged. If you also continued it locally, the sandbox's copy is saved under `~/.glia/tasks/<id>-sessions/`.

## Limits

- Nothing collects the work for you. If you don't fetch within `idleMinutes` after axon finishes, Railway destroys the sandbox and the work is lost.
- The sandbox's `models.json` holds only the providers from the config. An unmapped session model needs a routed fallback in `model` or `--model`.
- Tasks leave `refs/glia/<id>/` and branch `glia/<id>` in your repository. Delete them yourself when you're done.
