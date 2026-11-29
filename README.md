# Stremio API Reference

A robust reference implementation for syncing your Stremio library and watch history, featuring multi-profile support, batching, rate-limiting, crash-safe resumability, and a total guarantee that no items are ever missed. See `src/stremio_sync.py` for the heavily documented implementation, ready to run as-is or port to other languages.

- Author: [Arcitec](https://github.com/Arcitec/stremio_api_tools)
- License: [The Unlicense](LICENSE)

## Usage

### 1. Requirements

The [uv Package Manager](https://docs.astral.sh/uv/getting-started/installation/) must be installed on your system.

### 2. Get Your Stremio `authKey`

- **Master `authKey` (access to all profiles):** Log into your [Stremio account settings](https://www.stremio.com/acc-settings), open Developer Tools (`F12`), and run:

```js
JSON.parse(localStorage.getItem("profile")).authKey;
```

- **Master and active sub-profile `authKey`:** Log into [Stremio Web](https://web.stremio.com/), open Developer Tools (`F12`), and run:

```js
(() => {
  const p = JSON.parse(localStorage.getItem("profile"));
  const v = {masterKey: p.masterKey ?? p.auth.key, profileKey: p.auth.key};
  console.log(JSON.stringify(v, null, 2));
})();
```

> [!NOTE]
> Logging out of your Stremio account in the browser may invalidate the copied `authKey` (and any cached sub-profile keys), requiring you to log back in and extract a new key.

### 3. Sync Your Library & Watch History

Fetch a profile's entire Stremio library (saved items + watch history) to `output/<profile_id>/stremio_data.json`. Re-running the command performs an incremental update or resumes an interrupted sync:

```bash
uv run ./src/stremio_sync.py --batch-size 500 --sleep 5 --debug "your_auth_key"
```

- **Multi-profile support:** By default, the command syncs the profile associated with the supplied `auth_key` (the primary/master profile when using a master key). When using a master `auth_key`, you can list and sync sub-profiles with `--list-profiles`, `--profile <name_or_id>`, and `--pin <pin>` (see `--help` for all options, including `STREMIO_*` environment variables).
- **Tip:** Run with `--list-profiles` to inspect all profiles on the account and verify which profile your `auth_key` belongs to (this works with both master and sub-profile keys).

### 4. Utility Scripts

- **View library & watch statistics:**

```bash
uv run ./src/library_stats.py "output/<profile_id>/stremio_data.json"
```

- **(Developers) Check for duplicate item IDs in Stremio's backend:**

Requires debug logs from `--debug` or `--debug-dangerous`, and is only accurate immediately after a full, non-incremental sync:

```bash
uv run ./src/find_api_dupes.py "output/<profile_id>"
```
