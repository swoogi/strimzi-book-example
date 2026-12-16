# 3장 실습: 노드 풀·복제·스토리지 설계 확인

이 실습은 온라인 커머스의 주문 이벤트 클러스터를 컨트롤러 3개로 이루어진 노드 풀과
브로커 3개로 이루어진 노드 풀로 구성한다. 실제 노드 ID와 Pod, RF·ISR·쓰기 승인 조건,
Pod에서 PVC·PV·kind 노드 경로로 이어지는 저장 위치를 확인한다. 마지막에는 서로
다른 `deleteClaim` 값이 PVC·PV·파일 수명에 미치는 영향을 비교한다.

## 사양

- Strimzi 1.4.0, Kafka 4.4.0, kind 0.33.0, Kubernetes 1.36.4를 사용한다.
- Docker VM에 4 CPU·약 8GiB를 할당한다. 이 값과 manifest의 자원값은
  Kafka의 최소 요구량이나 처리 성능을 뜻하지 않는다.
- 클러스터는 `strimzi-ch03-design`, 컨텍스트는
  `kind-strimzi-ch03-design`, 네임스페이스는 `kafka`다.
- `prepare.sh`는 kind와 Cluster Operator까지만 만든다. Kafka·노드 풀·토픽·
  메시지는 아래 순서에서 직접 구성한다.
- `controllers`는 컨트롤러 3개, PVC 각 1Gi와 `deleteClaim: true`를 사용한다.
  `brokers`는 브로커 3개, PVC 각 5Gi와 `deleteClaim: false`를 사용한다.
  서로 다른 삭제 결과를 관찰하기 위한 구성이지 운영 권장 조합은 아니다.
- `orders`는 파티션 1개, 복제 계수 3, 최소 ISR 2다. 제공 데이터는 3건이며
  프로듀서는 `acks=all`을 사용한다.
- 모든 Kafka Pod는 하나의 kind 노드에 놓인다. 역할과 쓰기 조건은 확인할 수 있지만
  물리 호스트·장애 도메인별 가용성은 확인하지 않는다.

Strimzi 1.4.0의 KRaft 컨트롤러는 정적 쿼럼을 사용하므로 구성 뒤 컨트롤러 역할
노드 풀을 증감하거나 새 컨트롤러 풀을 추가·삭제하는 작업은 지원되지 않는다. 처음
설계할 때 컨트롤러 3개와 장애 도메인 배치를 정한다.

`references/production-placement.yaml`에는 운영 환경의 배치 조건을 선언한 CR 세 개가
들어 있다. 이 파일은 현재 단일 노드 실습에 적용하지 않는다. 실제 노드에
`topology.kubernetes.io/zone` 레이블이 있고 세 개 이상의 장애 도메인과 해당 영역의
스토리지가 준비된 환경에서 값을 맞춘다. `minDomains: 3` 없이
`topologySpreadConstraints`의 `maxSkew: 1`만 두면 스케줄러가 볼 수 있는 도메인이
하나일 때 모든 Pod가 같은 도메인에 놓여도 조건을 충족할 수 있다. Pod 분산 규칙과
`Kafka.spec.kafka.rack.topologyKey`는 각각 Pod 위치와 Kafka 복제본의 rack 정보를
담당하므로 함께 검토한다.

## 실행 순서

저장소 루트에서 시작한다. 같은 이름의 클러스터나 `.kubeconfig`가 있으면 준비
스크립트가 기존 환경을 바꾸지 않고 중단한다.

### Operator까지 준비

<!-- snippet:start ch03d-input-01 -->
```bash
cd examples/ch03-cluster-design
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch03-design
```
<!-- snippet:end ch03d-input-01 -->

화면에 `Setup complete`가 나오면 표시된 연결 명령을 현재 터미널에서 실행한다.

### 노드 풀과 Kafka 구성

<!-- snippet:start ch03d-input-02 -->
```bash
kubectl -n kafka apply \
  -f manifests/controllers.yaml -f manifests/brokers.yaml
kubectl -n kafka apply -f manifests/kafka.yaml
kubectl -n kafka wait \
  kafka/commerce-kafka --for=condition=Ready --timeout=600s
kubectl -n kafka get kafkanodepool
kubectl -n kafka get pods \
  -l strimzi.io/cluster=commerce-kafka -o wide
```
<!-- snippet:end ch03d-input-02 -->

두 풀의 `NODEIDS`는 합쳐서 여섯 개이며 실행 시 배정된다. 컨트롤러와 브로커가
특정 번호를 가져야 한다고 가정하지 않는다. Kafka Pod 여섯 개가 Ready인지와 실제
Kubernetes 노드도 함께 확인한다.

### 토픽·클라이언트와 첫 쓰기

<!-- snippet:start ch03d-input-03 -->
```bash
kubectl -n kafka apply \
  -f manifests/topic.yaml -f manifests/client.yaml
kubectl -n kafka wait \
  kafkatopic/orders --for=condition=Ready --timeout=180s
kubectl -n kafka wait \
  pod/kafka-client --for=condition=Ready --timeout=180s
bash verify-messages.sh
bash inspect-replication.sh
```
<!-- snippet:end ch03d-input-03 -->

`verify-messages.sh`는 현재 끝 오프셋을 읽고 3건을 추가한 뒤 이번 범위만 다시
읽는다. 반복하면 기존 데이터는 남고 3건이 더 늘어난다. `inspect-replication.sh`에서
RF 3, ISR 3, 최소 ISR 2를 확인하고 KRaft 컨트롤러 3개와 브로커 Observer를 구분한다.

### ISR 2에서 쓰기 확인

다음 보조 도구는 Cluster Operator를 잠시 0개로 줄인 뒤 현재 `orders` 리더가 아닌
브로커 Pod 하나를 삭제한다. Operator가 멈춘 동안 Cluster Operator가 맡는 Kafka·
KafkaNodePool 선언 변경은 조정되지 않는다. 별도 Pod인 Topic Operator는 계속 실행된다.
이 단계는 메시지를 3건 추가하며, 완료 뒤에도 Operator는 0개다.

<!-- snippet:start ch03d-input-04 -->
```bash
bash change-broker-state.sh stop-one
bash verify-messages.sh
```
<!-- snippet:end ch03d-input-04 -->

`orders`의 실제 ISR이 2이고 `min.insync.replicas=2`이므로 `acks=all` 쓰기가
성공하고 끝 오프셋이 3 증가해야 한다. `acks=all`은 그 시점의 ISR 전체가 복제에
참여한 뒤 승인받도록 요청한다. 최소 ISR 2는 고정된 승인 응답 수가 아니라 쓰기를
허용할 가장 작은 ISR 크기다.

### ISR 1에서 쓰기 거부 확인

두 번째 명령은 남은 팔로어 Pod를 삭제한다. 리더는 유지하지만 ISR이 1로 줄어든다.

<!-- snippet:start ch03d-input-05 -->
```bash
bash change-broker-state.sh stop-second
bash verify-rejected-write.sh
```
<!-- snippet:end ch03d-input-05 -->

검증 도구는 `acks=all` 전송의 원시 오류와 프로듀서 종료 상태를 표시한다. Kafka
console producer가 오류를 낸 뒤에도 종료 상태가 0일 수 있으므로 그것만으로 성공을
판정하지 않는다. 검증 도구는 실제 ISR이 1이고 최소 ISR이 2일 때 `NotEnoughReplicas` 계열 오류가 발생하고
전송 전후의 끝 오프셋이 같은지 확인한다. 이 조건을 모두 충족하면 정상 종료한다. 다른 오류나
단순 시간 초과만 나오면 결과를 판정하지 않고 실패한다.

### Pod와 쓰기 복구

<!-- snippet:start ch03d-input-06 -->
```bash
bash change-broker-state.sh recover
bash verify-messages.sh
```
<!-- snippet:end ch03d-input-06 -->

복구 명령은 Cluster Operator를 1개로 되돌린다. 브로커 Pod 3개가 Ready이고 ISR이
3으로 돌아온 뒤 끝난다. 컨트롤러 Pod 3개도 함께 Ready인지 확인한다. 이어진 송수신에서 3건과 끝 오프셋 증가를 확인해야 복구 뒤
쓰기가 가능하다고 판정한다. 이 실험에서는 단일 kind 노드에서 Pod가 사라진 상황을 다룬다. 물리
호스트 고장, 브로커 축소, 파티션 재배치나 데이터 복구 절차를 검증하지 않는다.

### PVC·PV와 실제 경로 확인

<!-- snippet:start ch03d-input-07 -->
```bash
kubectl get storageclass standard -o yaml
kubectl -n kafka get pvc
bash inspect-storage.sh
```
<!-- snippet:end ch03d-input-07 -->

`inspect-storage.sh`는 각 Kafka Pod의 `data-0` 볼륨에서 PVC claimName, PVC의
volumeName, PV claimRef와 `hostPath`를 따라간다. 마지막 경로는 macOS 호스트의
직접 경로가 아니라 kind 노드 컨테이너 안의 local-path 디렉터리다.

두 풀은 JBOD 형식으로 볼륨 목록을 선언하지만 이 실습에서는 볼륨 하나만 사용한다.
볼륨 `id: 0`이 Pod의 `data-0`에 대응한다. 이 0은 Kafka 노드 ID와 다른 식별자이며
모든 Kafka 노드가 자기 볼륨 0을 가진다. `kraftMetadata: shared`는 이 볼륨에 KRaft
메타데이터 로그를 함께 둔다. 브로커 볼륨에는 토픽 로그도 저장된다.

`standard`에는 `volumeBindingMode: WaitForFirstConsumer`가 설정돼 있어 PVC를 사용하는 Pod의
스케줄링 조건에 맞춰 PV가 바인딩된다. 이 local-path PV에는 kind 노드 affinity가
생기므로, 다른 Kubernetes 노드에 Pod만 옮겨 같은 파일을 읽을 수 있다고 가정하지 않는다.

<!-- snippet:start ch03d-input-08 -->
```bash
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --topic-list orders
bash inspect-capacity.sh
bash inspect-resources.sh
```
<!-- snippet:end ch03d-input-08 -->

세 브로커의 `orders-0` 로그 디렉터리와 오류·지연을 확인한다. local-path 환경에서
PVC의 5Gi는 요청이고 PV의 5Gi는 provisioner가 보고한 capacity다. local-path
프로비저너는 이 값을 PVC별 파일시스템 quota로 강제하지 않는다. `df`가 보여 주는 공유 kind 노드
파일시스템 전체 크기를 각 PVC의 5Gi 제한으로 읽지 않는다. 자원 조회값도
선언한 request·limit·JVM 힙이며 실제 사용량이 아니다.

### 삭제 정책과 남은 파일 확인

먼저 삭제 전 PVC·PV·경로를 로컬 비교 파일에 기록한다. 이 파일에는 인증 정보가
없다. Kafka CR을 삭제한 뒤에도 노드 풀과 PVC가 남는지 먼저 확인한다.

<!-- snippet:start ch03d-input-09 -->
```bash
bash record-deletion-baseline.sh
kubectl -n kafka delete \
  kafka/commerce-kafka --timeout=180s
kubectl -n kafka get kafkanodepool,pvc
```
<!-- snippet:end ch03d-input-09 -->

이제 두 노드 풀을 명시적으로 삭제하고 Pod가 사라질 때까지 기다린다.

<!-- snippet:start ch03d-input-10 -->
```bash
kubectl -n kafka delete \
  kafkanodepool brokers controllers --timeout=180s
kubectl -n kafka wait pod \
  -l strimzi.io/cluster=commerce-kafka \
  --for=delete --timeout=180s
bash inspect-retained-storage.sh
```
<!-- snippet:end ch03d-input-10 -->

컨트롤러의 `deleteClaim: true`는 PVC를 지운다. `standard` StorageClass의
`reclaimPolicy: Delete`에 따라 PV와 kind 노드 경로도 사라져야 한다. 브로커의
`deleteClaim: false`는 PVC·PV와 각 `orders-0` 파일을 남긴다. 파일이 남으면 누가
데이터를 관리할지 정해야 한다. 파일이 남았다고 해서 Kafka 복구가 보장되지는 않는다.

## 실습 마치기

<!-- snippet:start ch03d-input-11 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch03d-input-11 -->

`cleanup.sh`는 `strimzi-ch03-design`과 전용 `.kubeconfig`, 삭제 비교용 로컬 상태
파일만 제거한다. 다른 클러스터·예제 파일·Docker 이미지 캐시는 남긴다. 삭제 실패
시 kubeconfig를 유지하므로 원인을 확인하고 다시 실행한다.

## 실패 진단과 재실행

시간 초과를 성공으로 간주하지 않는다. 실습 중 Operator가 0개인 상태에서 예상하지
않은 실패가 났거나 중단 실험을 더 진행하지 않기로 했다면 다른 작업이나 정리보다
먼저 다음 복구 명령을 실행해 Operator 1개·Kafka Pod 6개·ISR 3을 확인한다.

```bash
bash change-broker-state.sh recover
kubectl -n kafka get kafka,kafkanodepool,pods,pvc
kubectl -n kafka get events --sort-by=.metadata.creationTimestamp
kubectl -n kafka logs \
  deployment/strimzi-cluster-operator --tail=80
```

전체를 처음부터 다시 실행하려면 `bash cleanup.sh`로 전용 환경을 지운 뒤 준비부터
시작한다. 조회 스크립트는 리소스를 바꾸지 않는다. `verify-messages.sh`는 실행마다
3건을 추가하고, 중단 도구는 후속 상태를 의도적으로 바꾸므로 위 순서를 지킨다.

## 보조 스크립트

| 명령 | 관찰·변경 범위 |
|---|---|
| `verify-messages.sh` | 시작 오프셋 뒤에 3건을 쓰고 같은 범위의 내용과 끝 오프셋을 대조 |
| `inspect-replication.sh` | 노드 ID, RF·ISR·최소 ISR과 KRaft 쿼럼을 읽기 전용 조회 |
| `change-broker-state.sh` | 팔로어 Pod를 단계별로 중단하거나 Operator와 ISR을 복구 |
| `verify-rejected-write.sh` | ISR 부족으로 쓰기가 거부될 때 오류와 종료 상태를 보고 끝 오프셋이 그대로인지 확인 |
| `inspect-storage.sh` | Pod→PVC→PV→kind 노드 경로와 실제 파일을 읽기 전용 조회 |
| `inspect-capacity.sh` | PVC 요청·상태 용량, `df`, `du`를 읽기 전용 비교 |
| `inspect-resources.sh` | 노드 풀 선언과 Kafka 컨테이너 자원 설정을 읽기 전용 비교 |
| `record-deletion-baseline.sh` | 삭제 전 6개 PVC·PV·경로를 로컬 파일에 기록 |
| `inspect-retained-storage.sh` | 컨트롤러 삭제와 브로커 PVC·PV·파일 보존을 읽기 전용 대조 |

`commands.sh`는 본문 명령의 참조 파일이며 직접 실행하면 안내를 표시하고 중단한다.
