# 1장 Strimzi로 첫 Kafka 실행하기

[English](README.en.md)

새 kind Kubernetes 클러스터에 Strimzi Cluster Operator를 설치하고 Kafka 클러스터
1개와 토픽을 구성한다. 메시지 3건을 전송해 수신한 내용과 입력을 대조한 뒤 실습 환경을
정리한다.

## 준비와 실행 조건

도구 설치·연결 점검은 [부록 A](../appendix-a/README.md),
전체 설명은 책 1장을 따른다.

- 기준 버전: kind 0.33.0, Kubernetes·kubectl 1.36.4, Strimzi 1.3.1, Kafka 4.3.1.
- Docker CLI와 실행 중인 Linux 컨테이너 환경, Bash가 필요하다.
- 노드·Kafka·Operator 이미지를 내려받을 네트워크 연결이 필요하다.
- macOS Colima ARM64, Docker VM 4 CPU·약 8GiB에서 실행했다. 최소 요구량을 뜻하지 않는다.
  Windows는 WSL2 터미널에서 실행한다. [WSL2 검증 환경](../appendix-a/README.md#wsl2-실행-검증)에서도
  Kafka 배포와 메시지 송수신을 확인했다.
- 클러스터는 `strimzi-ch01-first`, 컨텍스트는 `kind-strimzi-ch01-first`,
  연결 파일은 이 디렉터리의 `.kubeconfig`, 네임스페이스는 `kafka`다.
- 시작 상태는 실행 중인 Docker다. 이전 장의 클러스터·데이터를 사용하지 않는다.
  같은 이름의 클러스터나 연결 파일이 있으면 덮어쓰지 않고 정리 여부를 먼저 판단한다.
- 단일 브로커·파티션 1개·내부 평문 접속을 사용한다. PVC 요청은 5Gi이며 기본
  local-path 저장소의 물리적인 용량 제한을 의미하지 않는다.

명령은 저장소 루트에서 시작해 같은 터미널에서 순서대로 실행한다. 각 단계가 실패하면
다음 단계로 넘어가지 않고 아래 진단 안내에 따라 원인을 확인한다.

## 1. 새 클러스터 생성

<!-- snippet:start ch01-first-input-01 -->
```bash
cd examples/ch01-first-cluster
docker info
kind version
kubectl version --client
kind get clusters
```
<!-- snippet:end ch01-first-input-01 -->

목록에 같은 이름의 클러스터가 없는지 확인한 뒤 생성한다. `test`가 실패하면 기존
연결 파일을 확인하며, 용도를 모르는 파일을 삭제하지 않는다.

<!-- snippet:start ch01-first-input-02 -->
```bash
export KUBECONFIG="$PWD/.kubeconfig"
test ! -e "$KUBECONFIG" && test ! -L "$KUBECONFIG" &&
  kind create cluster --name strimzi-ch01-first --config kind.yaml \
    --kubeconfig "$KUBECONFIG" --wait 180s &&
  kubectl config use-context kind-strimzi-ch01-first &&
  kubectl get nodes &&
  kubectl get storageclass
```
<!-- snippet:end ch01-first-input-02 -->

노드가 `Ready`이고 기본 StorageClass가 있는지 확인한다. 리소스를 생성하거나 적용할 때는
실습 컨텍스트를 명시한다. 같은 터미널에서 조회할 때는 앞서 선택한 컨텍스트를 사용한다.
다른 터미널에서는 이 디렉터리로 이동해 연결 파일 지정과 컨텍스트 선택을 다시 한다.

## 2. Operator 설치

공식 설치 파일을 적용해 CRD와 RBAC 리소스, Cluster Operator Deployment를 생성한다.
Deployment의 준비된 복제본 수가 `1/1`인지 확인한다. 이 단계에서는 Kafka 브로커가
아직 없다.

<!-- snippet:start ch01-first-input-03 -->
```bash
kubectl --context kind-strimzi-ch01-first create namespace kafka
kubectl --context kind-strimzi-ch01-first -n kafka create \
  -f ../common/strimzi-1.3.1/operator.yaml
kubectl -n kafka rollout status \
  deployment/strimzi-cluster-operator --timeout=300s
kubectl -n kafka get deployments
```
<!-- snippet:end ch01-first-input-03 -->

## 3. Kafka와 토픽 선언

Kafka 리소스 `first-kafka`와 KafkaNodePool 리소스 `dual-role`을 선언한다. Cluster
Operator가 Kafka 리소스 상태에 기록한 `Ready=True`, 노드 풀의 노드 수 1, 브로커
Pod의 실행과 PVC의 `Bound`, 부트스트랩 Service를 확인한다.
`describe pod`의 `Volumes`에서 `ClaimName`이 조회한 PVC의 이름과 일치하는지 대조한다.

<!-- snippet:start ch01-first-input-04 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/kafka.yaml
kubectl -n kafka wait kafka/first-kafka --for=condition=Ready --timeout=600s
```
<!-- snippet:end ch01-first-input-04 -->

<!-- snippet:start ch01-first-input-13 -->
```bash
kubectl -n kafka get kafka,kafkanodepool,pods,pvc,services
kubectl -n kafka describe pod first-kafka-dual-role-0
```
<!-- snippet:end ch01-first-input-13 -->


주문 생성 이벤트를 담은 메시지를 저장할 `orders` 토픽을 KafkaTopic 리소스로 선언하고
Topic Operator가 실제 Kafka 토픽에 반영할 때까지 기다린다.

<!-- snippet:start ch01-first-input-05 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/topic.yaml
kubectl -n kafka wait kafkatopic/orders --for=condition=Ready --timeout=180s
```
<!-- snippet:end ch01-first-input-05 -->

## 4. 실제 토픽 조회

CLI를 실행할 클라이언트 Pod를 만든다. 토픽 조회 결과의 파티션·복제 계수는 1이고
파티션 0의 리더·복제본·ISR에는 같은 브로커 0이 표시되어야 한다.

<!-- snippet:start ch01-first-input-06 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client --for=condition=Ready --timeout=180s
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --describe --topic orders
```
<!-- snippet:end ch01-first-input-06 -->

## 5. 전송 위치를 기준으로 송수신 검증

`roundtrip.sh`는 `first-kafka`의 `orders` 파티션 0에 `data/orders.txt`의 세 줄을
추가하고 이번 전송분만 읽는다. 콜론은 메시지 값의 일부이며 키가 아니다. 실행 전에
다른 프로듀서가 이 토픽에 쓰지 않는지 확인한다.

<!-- snippet:start ch01-first-input-11 -->
```bash
bash roundtrip.sh
```
<!-- snippet:end ch01-first-input-11 -->

스크립트는 끝 위치 조회가 성공하고 결과가 `orders:0:<정수>` 한 줄일 때만 전송한다.
프로듀서가 성공한 뒤 끝 위치가 정확히 3 증가해야 컨슈머로 넘어가며, 수신한 표준 출력은
`data/orders.txt`와 `cmp`로 대조한다. 처음 실행하면 시작·끝 위치 0·3, 메시지 3건과
정확한 일치 메시지가 표시된다.

어느 단계든 실패하면 뒤 단계와 자동 재전송을 수행하지 않는다. 부분 전송 뒤 재시도하면
중복이 생길 수 있으므로 현재 끝 위치를 먼저 확인한다. 다시 실행하면 시작 위치 3에서
3건을 추가하고 끝 위치 6을 확인한다.

## 6. 준비 지연과 실패 조사

<!-- snippet:start ch01-first-input-09 -->
```bash
kubectl -n kafka get pods,pvc
kubectl -n kafka describe kafka first-kafka
kubectl -n kafka get events \
  --sort-by=.metadata.creationTimestamp
kubectl -n kafka logs deployment/strimzi-cluster-operator --tail=100
```
<!-- snippet:end ch01-first-input-09 -->

- kind 생성 실패: Docker 엔진 연결, 기존 이름·연결 파일, 이미지 다운로드를 확인한다.
- Operator 준비 실패: Pod의 이미지 다운로드·스케줄링 상태와 이벤트를 확인한다.
- Kafka 준비 실패: `describe kafka`의 `Status` → `Conditions`에서 `Type`·`Reason`·
  `Message`를 읽는다. `NotReady`의 `Status: True`는 준비되지 않았다는 뜻이다.
  `UnsupportedKafkaVersionException`이면 `Spec` → `Kafka` → `Version`을 제공 파일과
  대조한다. 다른 이유라면 메시지에 따라 브로커 Pod·PVC·이벤트와 Operator 로그를 확인한다.
- 토픽 준비 실패: 아래 명령으로 KafkaTopic의 `Status` → `Conditions`에서
  `Type`·`Status`·`Reason`·`Message`를 읽고, Topic Operator 로그의 `orders` 관련 오류와
  대조한다. `Ready` 조건의 `Status: False`도 준비되지 않았다는 뜻이다.
- 소비 시간 초과: 전송 오류, 토픽 이름·시작 위치·접속 주소를 확인한다. 건수만으로
  완료를 판단하지 않고 실제 메시지를 입력과 대조한다.

<!-- snippet:start ch01-first-input-14 -->
```bash
kubectl -n kafka describe kafkatopic orders
kubectl -n kafka logs deployment/first-kafka-entity-operator \
  -c topic-operator --tail=100
```
<!-- snippet:end ch01-first-input-14 -->

`-c topic-operator`는 Entity Operator Pod 안의 Topic Operator 컨테이너를 선택한다.
Cluster Operator는 Kafka 리소스의 `topicOperator: {}` 설정에 따라 이 Pod를 배포한다.
목록에는 `first-kafka-entity-operator-…`라는 이름으로 표시된다.

Pod가 준비되지 않았다면 목록에서 실제 이름을 골라 `kubectl -n kafka describe pod`로
이벤트와 컨테이너 상태를 확인한다. 시간 제한을 늘리거나 설치부터 반복하기 전에 원인을
좁힌다. 중간에 작업을 중단하면 클러스터와 연결 파일이 남는다. 필요한 진단을 마친 뒤
아래 정리 절차로 제거하고, 처음부터 다시 실행할 때 새 환경을 만든다.

## 7. 실습 마치기

이 장의 클러스터와 노드 안의 Kafka 데이터가 삭제된다. `deleteClaim: false`도 kind
클러스터 삭제 후 데이터를 보존하지 않는다. 보존할 데이터가 없는지 확인한 뒤 실행한다.
삭제 실패 시에는 연결 파일을 남겨 조사한다.

<!-- snippet:start ch01-first-input-10 -->
```bash
kind delete cluster --name strimzi-ch01-first \
  --kubeconfig "$PWD/.kubeconfig"
kind get clusters
```
<!-- snippet:end ch01-first-input-10 -->

클러스터 목록에서 `strimzi-ch01-first`이 사라졌는지 확인한 뒤 연결 파일과 변수를 정리한다.
삭제에 실패하면 연결 파일을 남겨 원인을 조사한다.

<!-- snippet:start ch01-first-input-12 -->
```bash
rm -f .kubeconfig
unset KUBECONFIG
```
<!-- snippet:end ch01-first-input-12 -->

삭제 후 목록에 `strimzi-ch01-first`이 없어야 한다. 호스트의 예제 파일과 이미지 캐시는
남는다. `unset`은 현재 터미널에 설정한 실습 변수를 해제한다.
