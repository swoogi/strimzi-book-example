# Appendix A. Prepare your lab environment

[한국어](README.md)

The labs use a local Docker Engine running Linux containers. Run `docker info` in the terminal
you will use for the labs and check that it shows a local Linux server. If the connection fails,
check that the engine is running, the Docker context selects the intended engine, and your user
has permission to connect.

On macOS, run the lab commands in the macOS terminal. The Docker CLI connects to the engine in a
Colima Linux VM. For a fresh setup, follow the [Homebrew and Colima commands](commands-macos.sh).
On Windows, use [PowerShell](commands-windows.ps1) to install or open Ubuntu under WSL2, then run
the Bash and Docker commands **inside Ubuntu**. On native Ubuntu, run them in the Linux terminal.
Start the scripts below from the repository root. Setup ends with the tool and connection checks;
[Chapter 1](../ch01-first-cluster/README.en.md) creates the Kubernetes and Kafka clusters.

On macOS ARM64, we checked the CLI installation and key Strimzi 1.3.1 exercises with an
existing Colima engine.

## Install kind and kubectl

If `kind v0.33.0` and the `kubectl v1.36.4` client are already available, skip the installation.
The installer needs Bash, curl, install, mktemp, and either sha256sum or shasum. If curl or CA
certificates are missing on Ubuntu, run `sudo apt-get update`, then
`sudo apt-get install -y ca-certificates curl`.

<!-- snippet:start appa-input-06 -->
```bash
bash examples/appendix-a/install-cli.sh
source "$HOME/.local/share/strimzi-book/env.sh"
```
<!-- snippet:end appa-input-06 -->

The installer detects ARM64 or AMD64 on macOS and Linux, including Ubuntu under WSL2.
It downloads kind and kubectl from their official distributions and verifies their SHA-256 checksums
before installing either tool. On a download or checksum failure, it removes its temporary files.
It installs into `~/.local/share/strimzi-book/bin` without administrator privileges, replacing
binaries with the same names in that directory. To choose another location, pass
`--prefix /absolute/path` and use the `source` command printed by the installer.

Sourcing `env.sh` puts the installed tools first in the current shell's search path. To apply it
in new terminals, add the following line once to `~/.zshrc` for zsh, `~/.bashrc` for Bash, or
`~/.bash_profile` for a macOS Bash login shell.

```bash
source "$HOME/.local/share/strimzi-book/env.sh"
```

If another version runs, check `command -v kind kubectl` and look for shell aliases or functions
with the same names.

## Additional tools by chapter

Chapters 7–9 and 11–13 need `jq`. Chapters 9, 14, 16, and 18 need `openssl`. Chapters 4 and 6
need Python 3.8–3.14 with `venv` and `pip`. Chapter 15 needs `curl`. Chapter 8 uses `shasum`
for its message checks. Chapter 9 also uses `base64`, `shasum`, and `mktemp`. The movement
observer in Chapter 10 uses the Python 3.8–3.14 standard library. For Chapter 17, Python 3 and
its standard library on the host are sufficient.

| Tool | macOS with Homebrew | Ubuntu, including WSL2 |
|---|---|---|
| jq | `brew install jq` | `sudo apt-get install jq` |
| OpenSSL | `brew install openssl@3` | `sudo apt-get install openssl` |
| Python | `brew install python@3.14` | `sudo apt-get install python3`. Chapters 4 and 6 also need `python3-venv`. |
| curl | `brew install curl` | `sudo apt-get install curl ca-certificates` |
| shasum | Check with `command -v shasum`. | `sudo apt-get install libdigest-sha-perl` |

On Ubuntu, refresh package lists with `sudo apt-get update`. On macOS, if the shell still selects
an older Python after installing Homebrew's Python 3.14, run
`export PATH="$(brew --prefix python@3.14)/libexec/bin:$PATH"` in the current shell. For an older
package that installs the `python3` link under `bin`, use that directory instead of `libexec/bin`.
Confirm the result with `command -v python3` and `python3 --version`.

- [kind Quick Start](https://kind.sigs.k8s.io/docs/user/quick-start/)
- [Install kubectl](https://kubernetes.io/docs/tasks/tools/)

## Install Docker Engine on Ubuntu 24.04

For a fresh installation, confirm Ubuntu 24.04 with `cat /etc/os-release` and systemd with
`ps -p 1 -o comm=`. Under WSL2, if PID 1 is not systemd, follow the
[WSL systemd instructions](https://learn.microsoft.com/en-us/windows/wsl/systemd), preserving
existing entries in `/etc/wsl.conf`, then restart the intended distribution.

<!-- snippet:start appa-input-04 -->
```bash
bash examples/appendix-a/install-docker-ubuntu.sh
```
<!-- snippet:end appa-input-04 -->

Run the installer as your regular user. It checks the Ubuntu release and systemd, then uses sudo
to install the current stable Docker packages, start the service, and add you to the `docker`
group. This group grants control over the engine. If the Docker CLI or a container runtime
package is already present, the installer stops. For an existing installation, check the service,
context, and permissions. A failed installation can leave packages or settings in place. Read
the error before retrying.

Log out and back in, or open a shell with the updated group using `newgrp docker`. Check
`docker info` in that shell. Stay in it for the labs and run `exit` when you finish. Use `systemctl status docker --no-pager` and `id -nG` to inspect
the service and your group membership. The same checks apply inside Ubuntu on WSL2.

- [Docker Engine installation on Ubuntu](https://docs.docker.com/engine/install/ubuntu/)
- [Official Docker installation script used by the lab installer](https://get.docker.com/)

## WSL2 validation

On Ubuntu 26.04.1 LTS (x86_64) under WSL2, we used an existing Docker Engine 29.8.2.
We used the shared CLI installer to install kind 0.33.0 and kubectl 1.36.4 in a separate
directory and verify their checksums. We did not test a fresh WSL2 installation or the
[Docker Engine installer for Ubuntu 24.04](#install-docker-engine-on-ubuntu-2404).

For Strimzi 1.4.0 and Kafka 4.4.0, we ran Chapters 1–16 and 18 one at a time, each on a new
kind cluster. We checked the Chapter 17 calculations without a cluster. Chapter 8 used the
Grafana API and Chapter 15 used the default address `127.0.0.1:18080`. In Chapter 10, Cruise
Control rejected the first approval request. The lab passed on a fresh cluster.

Clean up each chapter before starting the next. In the earlier Strimzi 1.3.1 tests, starting
multiple clusters at once triggered `too many open files` in `kube-proxy`. Grafana in Chapter 8
timed out but became ready when we ran that chapter alone. If the default port in Chapter 15
is busy, [choose a free port (Korean)](../ch15-bridge-operations/README.md#bridge-배포와-http-응답).

## Command references

The [macOS](commands-macos.sh), [Ubuntu](commands-ubuntu.sh), [Windows PowerShell](commands-windows.ps1),
and [shared](commands-common.sh) files group commands by step. Open the appropriate file and run
only the commands for your environment. Executing a reference file directly prints a message and exits.
