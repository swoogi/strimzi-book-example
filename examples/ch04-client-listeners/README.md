# 4장 리스너와 클라이언트 연결 경로 실습

이 실습은 Kubernetes 내부 Pod와 macOS 호스트에서 같은 Kafka에 접속한다. 내부
클라이언트는 Service DNS를 사용하고, 호스트 클라이언트는 kind의 고정 포트 매핑과
NodePort를 사용한다. 정상 주소, 잘못된 브로커 광고 포트, 복구된 주소를 차례로 비교한다.

## 준비 조건과 시작 상태

저장소 루트에서 `kind`, `kubectl`, Docker, Python 3.8~3.14를 사용할 수 있어야 한다. 기준
버전은 Strimzi 1.4.0, Kafka 4.4.0, kind 0.33.0, Kubernetes 1.36.4다. 호스트
클라이언트는 별도 Docker 컨테이너가 아니라 이 명령을 실행한 호스트의 Python
프로세스다. `prepare.sh`가 장 전용 가상환경을 만들고 Kafka 4.3과 Python 3.14까지
시험된 [`kafka-python 3.0.2`](https://github.com/dpkp/kafka-python/blob/3.0.2/docs/compatibility.rst)를
[PyPI wheel](https://pypi.org/project/kafka-python/3.0.2/) 해시와 함께 고정해 설치한다. 설치에는
패키지 다운로드를 위한 네트워크가 필요하며 전역 Python 환경과 패키지 캐시는 바꾸지 않는다.
Python 버전 확인과 `venv` 설치는
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
전역 `pip`는 필요하지 않으며 준비 스크립트가 전용 가상환경의 `pip`를 사용한다.

고정 호스트 포트 `19092`, `19093`, `19094`와 실패 관찰용 `19993`, `19994`를
다른 프로세스가 사용하지 않아야 한다. 준비 스크립트는 다섯 포트의 충돌, 같은 이름의
kind 클러스터, 기존 kubeconfig와 기존 가상환경을 먼저 검사한다. 충돌이 있으면 기존
대상을 덮어쓰지 않고 종료한다.

<!-- snippet:start ch04l-input-01 -->
```bash
cd examples/ch04-client-listeners
bash prepare.sh
```
<!-- snippet:end ch04l-input-01 -->

준비가 끝나면 다음 상태가 만들어진다.

- 전용 kind 클러스터 `strimzi-ch04-listeners`와 `kafka` 네임스페이스
- 컨트롤러 1개, 브로커 2개, 내부 평문 리스너 `9092`
- `orders` 토픽과 Kafka CLI가 있는 `kafka-client` Pod
- `.host-client-venv`의 호스트 Python 클라이언트

kind에는 호스트 포트 매핑이 있지만 Kafka에는 아직 외부 리스너가 없다. NodePort
Service와 광고 주소를 만드는 작업은 실습에서 직접 수행한다. 이 구성은 접속 경로를
보려는 작은 실습이며 운영 가용성이나 성능의 기준이 아니다.

현재 터미널에서 전용 kubeconfig와 컨텍스트를 선택한다.

<!-- snippet:start ch04l-input-02 -->
```bash
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch04-listeners
```
<!-- snippet:end ch04l-input-02 -->

## 내부 리스너 확인

내부 부트스트랩은 `commerce-kafka-kafka-bootstrap:9092`다. 첫 스크립트는 Pod에서
부트스트랩 주소로 접속한 뒤 메타데이터에 브로커 0과 1의 Service DNS가 모두 있는지 검사한다.
두 번째 스크립트는 전송 직전 끝 오프셋부터 내부 리스너로 고유 레코드 3건을 보내고,
같은 구간을 읽어 내용과 오프셋 증가를 대조한다.

<!-- snippet:start ch04l-input-03 -->
```bash
bash inspect-internal.sh
bash verify-internal.sh
```
<!-- snippet:end ch04l-input-03 -->

정상적으로 끝나려면 브로커 주소 2개가 표시되고 producer 종료 상태가 0이어야 한다.
오프셋이 3 증가하고 소비한 내용도 입력과 일치해야 한다. 스크립트를 다시 실행하면 같은 값의 레코드 3건이 추가되며,
이번 실행의 시작 오프셋부터 다시 대조한다.

## 외부 NodePort 리스너 추가

`kafka-external.yaml`은 기존 내부 리스너를 유지하고 평문 `nodeport` 리스너를 추가한다.
Kafka의 리스너 포트 9094, Service NodePort, macOS hostPort는 서로 다른 계층의 값이다.

| 용도 | macOS hostPort | kind containerPort·NodePort | Service port |
|---|---:|---:|---:|
| 부트스트랩 | 19092 | 30092 | 9094 |
| 브로커 0 | 19093 | 30093 | 9094 |
| 브로커 1 | 19094 | 30094 | 9094 |

`brokers[].broker`는 배열 순번이 아니라 실제 Kafka 노드 ID다. 준비 단계에서 브로커
노드 ID가 0과 1인지 확인한다. `advertisedPort`는 클라이언트에 돌려줄 macOS 포트이므로
19093과 19094를 사용한다.

<!-- snippet:start ch04l-input-04 -->
```bash
kubectl -n kafka apply -f manifests/kafka-external.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
```
<!-- snippet:end ch04l-input-04 -->

대기 스크립트는 지정한 generation과 `observedGeneration`, `Ready=True`, 브로커 Pod
2개, 외부 Service 3개의 NodePort를 함께 검사한다. 종료 직전에는 Kafka 객체 하나의
JSON 스냅샷에서 세 상태를 다시 판정한다. 다른 터미널에서 Kafka 선언을 바꾸면
generation 불일치로 종료한다.

이제 실제 Service와 호스트가 받은 메타데이터를 확인한다. TCP probe의 local·peer로는
hostPort가 열렸는지 확인한다. Kafka에 제대로 연결됐는지는 이어지는 MetadataResponse와 송수신으로
판정한다. Kafka 상태의 외부 부트스트랩 `127.0.0.1:30092`는 `advertisedHost`와 NodePort를 합친 값이다.
macOS 클라이언트는 `127.0.0.1:19092`로 시작한다.

<!-- snippet:start ch04l-input-05 -->
```bash
bash inspect-external.sh normal
bash verify-host-existing.sh
bash verify-host-to-internal.sh data/external-orders.txt
```
<!-- snippet:end ch04l-input-05 -->

메타데이터에는 `0=127.0.0.1:19093`과 `1=127.0.0.1:19094`가 나타나야 한다. 먼저
내부에서 쓴 최신 3건을 호스트가 읽는다. 이어 호스트가 `acks=all`로 별도 레코드 3건을
보내고 내부 Pod가 이번 오프셋 구간에서 같은 내용을 읽는다. 두 리스너가 서로 다른
토픽을 만드는 것은 아니다.

## 잘못된 브로커 주소 관찰

`kafka-bad-address.yaml`은 NodePort와 부트스트랩 hostPort를 그대로 두고 브로커가
광고할 포트만 닫힌 `19993`, `19994`로 바꾼다. 변경을 적용한 뒤 Cluster Operator가
현재 generation을 조정할 때까지 기다린다.

<!-- snippet:start ch04l-input-06 -->
```bash
kubectl -n kafka apply -f manifests/kafka-bad-address.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
```
<!-- snippet:end ch04l-input-06 -->

다음 조회는 부트스트랩 포트에서 Kafka MetadataResponse를 직접 읽는다. 이 조회가
성공하고 브로커 주소가 `19993`, `19994`로 바뀌어야 뒤이어 프로듀서가 전송에 실패한 원인을 광고 주소
문제로 좁힐 수 있다. 보조 스크립트는 두 포트가 닫혔는지도 다시 확인한다.

<!-- snippet:start ch04l-input-07 -->
```bash
bash inspect-external.sh bad
bash verify-rejected-host-write.sh
```
<!-- snippet:end ch04l-input-07 -->

호스트 프로듀서는 브로커 주소에서 `ECONNREFUSED` 또는 연결할 노드가 없다는 오류로
비정상 종료해야 한다. 검증 스크립트는 전송 전후의 내부 끝 오프셋이 같고 실패 검증용 레코드가
토픽에 없는지도 검사한다. 부트스트랩 TCP가 열렸다는 사실만으로 전송 성공을 판단하지 않는다.

## 정상 주소로 복구

실패 관찰이 끝나면 정상 선언을 다시 적용한다. 도중에 터미널을 닫았거나 앞 단계가
실패했어도 다른 검사를 계속하기 전에 이 복구부터 수행한다.

<!-- snippet:start ch04l-input-08 -->
```bash
kubectl -n kafka apply -f manifests/kafka-external.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
```
<!-- snippet:end ch04l-input-08 -->

메타데이터가 다시 19093과 19094를 가리키는지 확인하고 새 고유 레코드 3건을 보낸다.
내부 Pod가 같은 오프셋 구간에서 세 레코드를 읽으면 주소 수정 뒤 메시지 경로가
복구됐다고 판정한다.

<!-- snippet:start ch04l-input-09 -->
```bash
bash inspect-external.sh normal
bash verify-host-to-internal.sh data/recovered-orders.txt
```
<!-- snippet:end ch04l-input-09 -->

## 실패 조사와 정리

이전 버전에서 가상환경 설치가 중단되어 `.host-client-venv`의 소유 표식이 없다면
경로와 내용을 먼저 확인한다. 해당 실습에서 만든 디렉터리임을 확인했으면 사용하지
않는 이름으로 옮겨 보관한 뒤 준비를 다시 실행한다.

Kafka 변경 대기가 실패하면 `kubectl -n kafka get kafka commerce-kafka -o yaml`,
`kubectl -n kafka get pod,service`, `kubectl -n kafka get events`를 확인한다. 호스트
접속이 실패하면 Service의 NodePort, `inspect-external.sh`의 MetadataResponse,
호스트 포트를 다른 프로세스가 사용하는지도 순서대로 비교한다. 보안 설정은 이 실습에
없으므로 인증·권한을 먼저 바꾸지 않는다.

정상 실행에서도 `socks5_proxy is deprecated` 경고가 나올 수 있다. 이 예제는
별도 프록시를 설정하지 않으며, 이 라이브러리 경고는 브로커 연결 실패·종료 상태·
오프셋·소비 내용으로 판정하는 Kafka 송수신 결과와 구분한다.

정리 스크립트는 전용 kind 클러스터의 삭제를 확인한 뒤에만 장 전용 kubeconfig와
관리 표식이 있는 `.host-client-venv`를 제거한다. 삭제가 실패하면 두 로컬 경로를
보존한다. 다른 클러스터, 예제 원본, 전역 Python 패키지와 캐시는 삭제하지 않는다.
정리 스크립트가 전용 kind 클러스터를 삭제하므로 Kafka 클러스터 리소스와 PVC에
저장된 파일도 사라진다.

이전 Kafka 4.3.1 실습은 macOS ARM64 Colima에서 Python 3.14.6과 `kafka-python 3.0.2`로 실행했다.
[WSL2 검증 환경](../appendix-a/README.md#wsl2-실행-검증)에서는 Python 3.14.4와
`kafka-python 3.0.2`로 WSL2 터미널의 `127.0.0.1`을 통해 접속, 송수신, 실패 후 복구를 확인했다.

<!-- snippet:start ch04l-input-10 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch04l-input-10 -->
