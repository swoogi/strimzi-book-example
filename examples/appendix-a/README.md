# 부록 A 실습 환경 준비

[English](README.en.md)

Docker 엔진과 kind·kubectl을 준비하는 예제다. 먼저 사용할 터미널에서 `docker info`로
기존 엔진을 확인한다. 로컬 Linux 서버에 연결되면 Docker 설치는 건너뛴다. 연결 오류가
나면 재설치하기 전에 엔진의 실행 상태와 컨텍스트, 권한을 확인한다. 운영체제별 명령은 이 디렉터리의 명령 참조 파일에서 확인한다.

아래 스크립트는 예제 저장소 루트에서 실행한다. Windows에서는 PowerShell로 WSL2의
Ubuntu를 연 뒤 Ubuntu 내부에서 Bash 명령을 실행한다. 이 준비 과정에서는 Kubernetes나
Kafka를 생성하지 않는다. 준비를 마치면 [1장 예제](../ch01-first-cluster/README.md)로 이동한다.

## kind·kubectl

kind `v0.33.0`과 kubectl 클라이언트 `v1.36.4`를 이미 실행할 수 있다면 설치를 생략한다.
설치에는 Bash, curl, install, mktemp와 sha256sum 또는 shasum이 필요하다. Ubuntu에서
curl이나 CA 인증서가 없다면 `sudo apt-get update` 후
`sudo apt-get install -y ca-certificates curl`로 준비한다.

<!-- snippet:start appa-input-06 -->
```bash
bash examples/appendix-a/install-cli.sh
source "$HOME/.local/share/strimzi-book/env.sh"
```
<!-- snippet:end appa-input-06 -->

- macOS·Linux의 ARM64·AMD64를 판별한다. Windows에서는 WSL2 안에서 실행한다.
- kind 0.33.0과 kubectl 1.36.4를 공식 배포처에서 다운로드한다.
- 공식 배포 파일과 함께 제공되는 SHA-256 값으로 파일을 검사한다. 다운로드나 체크섬 검사에
  실패하면 설치 단계 전에 중단하고 임시 파일을 정리한다.
- 설치 위치는 `~/.local/share/strimzi-book/bin`이다. 이 디렉터리에 같은 이름의 파일이 있으면
  교체하고 다른 위치에 설치한 도구는 변경하지 않는다. 관리자 권한은 사용하지 않는다.
- `env.sh`를 읽으면 현재 터미널에서 설치한 도구를 우선 사용한다. 셸 시작 파일은
  자동으로 수정하지 않는다. 새 터미널에서는 `source` 명령을 다시 실행한다.
- 별도 설치 위치가 필요하면 `--prefix /절대/경로`를 사용한다. 해당 경로의 `bin`과
  `env.sh`에 설치하며, 출력에 표시된 `source` 명령으로 경로를 적용한다.

새 터미널을 열 때마다 경로가 자동으로 적용되게 하려면 다음 한 줄을 셸 시작 파일에 넣는다.
zsh는 `~/.zshrc`, Bash는 `~/.bashrc`에 넣는다. macOS의 Bash 로그인 셸은
`~/.bash_profile`을 사용한다. 이미 설정했다면 중복해서 추가하지 않는다.

```bash
source "$HOME/.local/share/strimzi-book/env.sh"
```

설치 후에도 이전 도구가 실행되면 `command -v kind kubectl`으로 경로를 확인한다.
같은 이름의 셸 별칭이나 함수가 있으면 그 설정도 확인한다.

## 장별 추가 도구

7~9·11~13장의 `jq`, 9·14·16·18장의 `openssl`, 4·6장의 Python 3.8~3.14·`venv`·`pip`,
15장의 `curl`은 각 장의 준비 명령을 실행하기 전에 확인한다.
빠진 도구는 아래 표에서 해당 장에 필요한 것만 설치한다.
8장의 송수신 검증에는 `shasum`이, 9장의 준비·검증에는 `base64`·`shasum`·`mktemp`가 필요하다.
10장의 이동 관찰에는 Python 3.8~3.14의 표준 라이브러리만 사용한다.
17장의 이전 계획 계산에는 호스트의 Python 3과 표준 라이브러리만 필요하다.

| 도구 | macOS (Homebrew) | Ubuntu·WSL2 Ubuntu |
|---|---|---|
| jq | `brew install jq` | `sudo apt-get install jq` |
| OpenSSL | `brew install openssl@3` | `sudo apt-get install openssl` |
| Python | `brew install python@3.14` | `sudo apt-get install python3` (4·6장은 `python3-venv`도 필요) |
| curl | `brew install curl` | `sudo apt-get install curl ca-certificates` |
| shasum | `command -v shasum`으로 확인 | `sudo apt-get install libdigest-sha-perl` |

Ubuntu에서 패키지 목록을 갱신하려면 `sudo apt-get update`를 사용한다.
macOS에서 Homebrew의 Python 3.14를 설치했는데 다른 `python3`가 선택되면 현재 셸에서
`export PATH="$(brew --prefix python@3.14)/libexec/bin:$PATH"`를 실행한다.
이전 패키지에서 `python3` 링크가 `bin` 아래에 있다면 `libexec/bin` 대신 `bin`을 지정한다.
`command -v python3`과 `python3 --version`으로 선택된 경로와 버전을 확인한다.

- [kind Quick Start](https://kind.sigs.k8s.io/docs/user/quick-start/)
- [kubectl 설치](https://kubernetes.io/docs/tasks/tools/)

## Ubuntu 24.04의 Docker Engine

<!-- snippet:start appa-input-04 -->
```bash
bash examples/appendix-a/install-docker-ubuntu.sh
```
<!-- snippet:end appa-input-04 -->

일반 사용자로 실행한다. 스크립트는 Ubuntu 24.04와 systemd를 확인한 뒤 sudo로
패키지를 설치하고 서비스를 시작한다. 이어 현재 사용자를 docker 그룹에 추가한다.
Docker 그룹은 엔진 관리 권한을 부여한다. 설치 시점의 안정 버전을 사용한다.

Docker 명령이나 기존 컨테이너 런타임 패키지가 있으면 설치하지 않는다. 이미 Docker가
있지만 연결에 실패한다면 재설치 대신 서비스·컨텍스트·사용자 권한을 확인한다.
설치 도중 실패하면 일부 패키지나 설정이 남을 수 있으므로 오류를 먼저 확인한다.

로그아웃 후 새 로그인 세션에서 `docker info`를 실행한다. 현재 터미널에서는
`newgrp docker`로 그룹을 적용한 새 셸을 열 수도 있다. 이 셸에서 실습을 계속하고
실습을 마친 뒤 `exit`로 나간다. WSL2에서도 같은 방법을 사용한다.
이 스크립트는 실습용 신규 설치에만 사용한다.

실행 전 `cat /etc/os-release`로 Ubuntu 24.04를, `ps -p 1 -o comm=`으로 systemd를
확인한다. WSL2에서 systemd가 아니면 부록 A에 따라 설정을 바꾸고 해당 배포판을 다시 시작한다.
기존 `/etc/wsl.conf`를 보존하면서 필요한 항목만 편집한다. 스크립트가 이 파일을 바꾸거나
WSL 배포판을 재시작하지는 않는다. 설치 후 로컬 서비스는 `systemctl status docker --no-pager`,
현재 그룹은 `id -nG`로 확인한다.

- [Docker Ubuntu 설치 안내](https://docs.docker.com/engine/install/ubuntu/)
- 실제 실행하는 공식 스크립트: [get.docker.com](https://get.docker.com/)
- [WSL systemd 안내](https://learn.microsoft.com/ko-kr/windows/wsl/systemd)

macOS에서는 [Homebrew·Colima 명령](commands-macos.sh)을 사용한다. macOS ARM64에서 공통 CLI를
격리 경로에 설치하고 기존 Colima 엔진 연결과 Strimzi 1.3.1 주요 실습을 확인했다.

## WSL2 실행 검증

WSL2 Ubuntu 26.04.1 LTS(x86_64)에서 기존 Docker Engine 29.8.2를 사용했다.
공통 CLI 스크립트로 kind 0.33.0과 kubectl 1.36.4를 별도 경로에 설치하고 체크섬을 확인했다.
WSL2를 새로 설치하거나 [Ubuntu 24.04용 Docker Engine 설치 절차](#ubuntu-2404의-docker-engine)를
실행하지는 않았다.

Strimzi 1.4.0·Kafka 4.4.0 실습은 1~16장과 18장을 한 장씩 새 kind 클러스터에서 실행했다.
17장은 클러스터 없이 이전 계획을 검산했다. 8장은 Grafana API로 확인했고 15장은 기본 주소
`127.0.0.1:18080`을 사용했다. 10장은 첫 승인 요청이 거부돼 새 클러스터에서 다시 실행했다.

한 장의 정리 절차를 마친 뒤 다음 장을 시작한다. 이전 1.3.1 검증에서 여러 클러스터를 동시에
시작하자 `kube-proxy`에 `too many open files` 오류가 났다. 8장도 Grafana 준비 시간이
초과돼 따로 실행했다. 15장의 기본 포트가 사용 중이면
[빈 포트로 바꾼다](../ch15-bridge-operations/README.md#bridge-배포와-http-응답).

## 명령 참조 파일

이 디렉터리의 `commands`로 시작하는 셸·PowerShell 파일에는 본문 명령을 구간별로
모아 두었다. 파일 전체를 실행하는 용도가 아니므로 직접 실행하면 안내와 함께 중단한다.
실습은 본문의 명령을 순서대로 입력하고, 부록은 해당 운영체제의 절차만 따른다.
