# EpochFS

A user-space, zero-intrusion, Git-coexisting versioned workspace and verifiable attribution filesystem for coding agents.

## Environment Requirements

- **Linux / WSL2 native `ext4` only**: Controlled workspaces and `$XDG_STATE_HOME/epochfs` must reside on native Linux `ext4`. Do **not** place them on `/mnt/<drive>` (`9p` / `drvfs`), which breaks POSIX lock semantics, timestamp fidelity, and performance.
- **Toolchain**: Add Cargo to `PATH` before building or running:
  ```bash
  export PATH="$HOME/.cargo/bin:$PATH"
  ```
- **Preflight & Build**: Run `bash scripts/build.sh --check-only` to verify `ext4`, `/dev/fuse`, `fusermount3`, and toolchain prerequisites, or `bash scripts/build.sh` for a full release build (`libfuse3-dev` / `pkg-config` are not required because `fuser` uses its pure-Rust protocol stack).

## Quick Usage (Day 3 Write Interception, History & Stats)

```bash
export PATH="$HOME/.cargo/bin:$PATH"
epochfs init --lower ~/ws_lower
epochfs mount --lower ~/ws_lower --mountpoint ~/ws --coalesce-ms 200 --branch main &
epochfs status --lower ~/ws_lower --json
epochfs history --lower ~/ws_lower --limit 20
epochfs stats --lower ~/ws_lower --json
epochfs unmount --mountpoint ~/ws
```

`bash scripts/build.sh` also compiles the static C11 test fixture `target/bin/static_patcher` (`fixtures/static_patcher.c`) to verify FUSE interception of statically linked binaries:

```bash
./target/bin/static_patcher ~/ws/patched.txt "payload" --chunks 4 --fsync
epochfs history --lower ~/ws_lower --path patched.txt
```

Run the end-to-end mount + write-interception + Git smoke test:

```bash
bash scripts/smoke_mount.sh
```

## Current FUSE Limits

The Day 2 FUSE pass-through adapter has the following intentional limits:
- Hard links (`link`) return `EPERM` to callers (the kernel FUSE layer translates the adapter's `ENOSYS` for `link` into `EPERM`).
- Special device nodes and FIFOs (`mknod` / `mkfifo`) are unsupported (`ENOSYS`).
- Extended attributes (`xattr`) and POSIX ACLs are not passed through, and directory ACL default masks are not applied.

## Crate Layout

- `crates/epochfs-core`: Platform-independent domain model, platform traits, CAS, WAL/SQLite metadata, write coalescing, versioning, concurrency policies, ReadSet/claims, GC/privacy, and Git bridge.
- `crates/epochfs-linux`: Linux adapter using pure-Rust `fuser` (`/dev/fuse`), `fusermount3`, cgroup v2 / subreaper / `/proc` attribution.
- `crates/epochfs-cli`: `epochfs` CLI binary and controlled session launcher (`epochfs run`).
- `crates/epochfs-mcp`: Stdio JSON-RPC MCP server binary (`epochfs-mcp`) for coding agent integration.
- `crates/epochfs-win` *(optional Day-11 work, not yet created)*: Planned Windows 11 WinFsp + Job Object adapter implementing the `epochfs-core` platform traits.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
