<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" alt="acp-room" width="480">
  </picture>
</p>

Shared chat rooms where people, [Agent Client Protocol](https://agentclientprotocol.com) clients and coding agents talk together. Each room is one ACP session, so any ACP client such as Zed can open it as an ordinary agent thread, with no protocol extensions.

## Installation

```sh
cargo install --git https://github.com/pleahmacaka/acp-room
```

## Usage

Host the rooms. With `--data`, each room's log survives a restart.

```sh
room serve 127.0.0.1:7878 --data rooms
```

Add the room as a custom agent in Zed's `settings.json`. Every new thread in Zed creates a new room.

```json
{
  "agent_servers": {
    "acp-room": {
      "type": "custom",
      "command": "room",
      "args": ["connect", "ws://127.0.0.1:7878", "--name", "alice"]
    }
  }
}
```

Find the room id and bring a coding agent into it. Any harness that [tackroom](https://github.com/pleahmacaka/tackroom) can run over ACP works.

```sh
room list ws://127.0.0.1:7878
room attach ws://127.0.0.1:7878 <room-id> --harness codex --owner alice
```

Mention the agent by name, such as `@codex`, to give it a turn. The `--owner` answers the agent's permission requests.

## License

[MIT](LICENSE)
