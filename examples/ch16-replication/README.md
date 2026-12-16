# 16장 실습: 비Strimzi Kafka에서 MirrorMaker 2로 복제

이 실습에서는 기존 Kafka를 소스로 삼는다. 대상은 Kubernetes에서 실행하고 Strimzi
Operator로 관리하는 Kafka다. MirrorMaker 2는 소스에서 데이터를 읽어 대상에 쓴다.
소스는 공식 Apache Kafka 이미지와 정적 KRaft Deployment로 직접 관리한다.
주문 토픽과 소비 위치를 복제하면서 두 클러스터의 관리 방식과 인증 정보, ACL을 관리하는
주체가 어떻게 다른지 살펴본다. 두 클러스터에 직접 연결하고 권한 오류도 복구한다.

## 사전 조건과 고정 사양

- Docker, kind, kubectl, Bash, OpenSSL과 예제 저장소 전체가 필요하다.
  준비 전에 `openssl version`을 확인하고, 없으면
  [부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
- Strimzi 1.4.0, 대상 Kafka와 MM2 4.4.0, kind 0.33.0, Kubernetes 1.36.4를 사용한다.
- 전용 kind 클러스터 `strimzi-ch16`, 네임스페이스 `kafka`, 전용 `.kubeconfig`만
  만들고 정리한다.
- 소스는 `apache/kafka:4.3.1` JVM 이미지의 고정 다이제스트와 정적 KRaft 설정을
  Kubernetes Deployment와 Service로 직접 관리한다. 단일 combined broker/controller,
  `emptyDir`, 자체 생성한 7일짜리 CA는 로컬 실습 선택이며 운영 내구성·보안 사양이 아니다.
- 대상 Kafka는 Kubernetes에서 실행한다. Cluster Operator는 `Kafka`, `KafkaNodePool`,
  `KafkaMirrorMaker2` 리소스를 브로커와 MirrorMaker 2 워커 구성에 반영하고, User
  Operator는 `KafkaUser` 리소스를 사용자와 ACL에 반영한다.
- 소스는 mTLS와 `StandardAuthorizer`, 대상은 TLS·SCRAM-SHA-512와 simple
  authorization을 사용한다. MM2 소스 계정은 읽기·설명 권한만 갖고, offset-sync 토픽은
  대상에 둔다. 토픽 ACL 복제는 끈다.
- `orders`는 세 파티션이다. DefaultReplicationPolicy에 따라 대상 이름은
  `legacy.orders`가 된다. 원격 데이터 토픽은 MM2가 생성·설정하며 KafkaTopic으로
  중복 선언하지 않는다.

## 시작 상태

`prepare.sh`는 소스 Kafka를 직접 배포하고 대상의 `Kafka`·`KafkaNodePool`·`KafkaUser`
리소스를 적용한 뒤 준비 상태를 기다린다. 보안 정보, 빈 `orders`와 실제 생산·소비용
CLI Pod도 준비한다. `KafkaMirrorMaker2` 리소스는 적용하지 않으며 데이터도 넣지 않는다.

<!-- snippet:start ch16-command-prepare -->
```bash
cd examples/ch16-replication
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch16
```
<!-- snippet:end ch16-command-prepare -->

준비가 중단되면 원인을 확인한 뒤 `bash cleanup.sh`로 전용 환경을 정리하고 처음부터
실행한다. 같은 이름의 클러스터나 kubeconfig가 있으면 준비를 거부한다.

## 소스 보안과 최초 소비 위치

소스 브로커가 인증서 없는 연결을 거부하는지 확인한다. 유효한 인증서가 있어도 ACL이
없으면 요청을 거부하고 관리자 연결은 허용하는지도 확인한다. 최초 이벤트 6건을 넣고 `shipping` 그룹 컨슈머로 실제
소비한 뒤 다음 읽기 위치를 커밋한다. 이 커밋은 Kafka의 다음 읽기 위치이며 외부 배송
업무의 완료 자체를 뜻하지 않는다.

<!-- snippet:start ch16-command-source -->
```bash
bash verify-source-security.sh
bash produce.sh initial
bash consume.sh source initial
```
<!-- snippet:end ch16-command-source -->

세 파티션에 두 건씩 기록되고 `offsets_committed`의 다음 위치가 모두 2여야 한다.
`consume.sh`는 120초 안에 정확한 event_id·key·partition·offset과 파티션별 커밋을
검사한다. `--max-messages` 출력만 성공 근거로 사용하지 않는다.

## 권한 실패와 복구

먼저 의도적으로 잘못된 대상 ACL을 적용한다. Kafka 4.4.0은 offset-sync 토픽 이름에
대상 별칭 `new`가 아니라 소스 별칭 `legacy`를 사용한다.

<!-- snippet:start ch16-command-permission-failure -->
```bash
kubectl -n kafka apply \
  -f changes/mm2-target-wrong-offset-sync-acl.yaml
bash wait-kafka-user.sh mm2-target
kubectl -n kafka apply -f manifests/mirror.yaml
bash verify-mm2-permission-failure.sh
```
<!-- snippet:end ch16-command-permission-failure -->

이 상태에서도 `KafkaMirrorMaker2` CR은 `Ready`이고 소스·체크포인트 커넥터와 태스크는
`RUNNING`이다. MirrorSourceConnector는 레코드도 `legacy.orders`로 복제한다. 그러나
워커 로그에는 `mm2-offset-syncs.legacy.internal=TOPIC_AUTHORIZATION_FAILED`,
`OffsetSyncWriter: Failure sending offset sync`, 체크포인트 저장소를 준비하는 예약 작업의
`TopicAuthorizationException`이 남고 대상 `shipping` 그룹은 생기지 않는다.
그룹 조회가 상태 0으로 끝나도 `GroupIdNotFoundException`을 출력할 수 있으므로,
검증은 이 오류 문구와 `shipping` 데이터 행이 없다는 사실을 함께 확인한다.

정상 ACL은 정확한 내부 토픽에만 권한을 준다. User Operator가 KafkaUser 변경을 조정할
때까지 기다리고 MM2 Pod를 교체한다. 이어서 새 레코드를 넣어 offset-syncs의 오프셋 대응이
실제로 생성되게 한다.

<!-- snippet:start ch16-command-permission-recovery -->
```bash
kubectl -n kafka apply -f manifests/target-users.yaml
bash wait-kafka-user.sh mm2-target
kubectl -n kafka delete pod \
  -l strimzi.io/name=orders-mirror-mirrormaker2
bash wait-mm2.sh
bash produce.sh resume
bash wait-offsets.sh target 3
bash wait-group.sh target 2 inactive
```
<!-- snippet:end ch16-command-permission-recovery -->

재개 배치를 복제한 뒤 대상 끝 위치는 3이다. 소스 `shipping` 그룹의 커밋은 아직 2이며,
체크포인트 커넥터가 이 위치를 변환해 대상 그룹에도 2를 커밋한다. offset-syncs와
checkpoints 토픽은 대상 클러스터에 있다.

## 활성 대상 그룹과 체크포인트

대상의 hold 컨슈머는 같은 `shipping` 그룹에 실제 참여해 레코드 3건을 읽지만 자동·수동
커밋을 하지 않는다. 그동안 소스의 `shipping` 그룹 컨슈머는 같은 레코드를 실제로 처리하고
다음 위치 3을 커밋한다.

<!-- snippet:start ch16-command-active-group -->
```bash
kubectl -n kafka apply -f manifests/active-target-consumer.yaml
bash wait-group.sh target 2 active
bash consume.sh source resume
bash check-group.sh target 2 active
bash wait-checkpoint.sh 3
bash check-group.sh target 2 active
kubectl -n kafka logs active-target-consumer
kubectl -n kafka delete pod active-target-consumer
bash wait-group.sh target 3 inactive
```
<!-- snippet:end ch16-command-active-group -->

`wait-checkpoint.sh 3`은 이 실습에서 같은 값이어야 하는 상류·하류 위치를 모두 검사한다.
체크포인트에는 세 파티션의 `upstreamOffset=3`, `downstreamOffset=3`이 기록되지만,
활성 대상 그룹 위치는 2에 머문다. hold 로그의 event-007~009, 파티션별 오프셋 2는
실제로 읽었다는 근거이고, 그룹 위치 2는 그 읽기를 커밋하지 않았다는 근거다.

대상 그룹이 비활성이 된 뒤 위치가 세 파티션 모두 3으로 동기화된다. 동기화는 비동기로 진행되므로
대기 명령으로 완료 여부를 확인한다. 매번 같은 시간이 걸린다고 가정하지 않는다.

## 토픽 설정과 복제 중단·재개

대표 설정 하나를 바꾸어 MirrorSourceConnector가 대상 원격 토픽에 같은 값을 적용하는지
확인한다.

<!-- snippet:start ch16-command-config -->
```bash
bash change-retention.sh 172800000
bash wait-retention.sh 172800000
```
<!-- snippet:end ch16-command-config -->

`KafkaMirrorMaker2`의 `replicas`를 0으로 줄여 워커 Pod가 없는 동안 마지막 이벤트
3건을 소스에 넣는다. 소스 끝 위치 4와 대상 끝 위치 3을 함께 확인한 다음 `replicas`를
다시 1로 늘린다.

<!-- snippet:start ch16-command-restart -->
```bash
kubectl -n kafka patch kafkamirrormaker2 orders-mirror \
  --type=merge -p '{"spec":{"replicas":0}}'
bash wait-mm2-scaled.sh 0
bash produce.sh final
bash wait-offsets.sh source 4
bash wait-offsets.sh target 3
kubectl -n kafka patch kafkamirrormaker2 orders-mirror \
  --type=merge -p '{"spec":{"replicas":1}}'
bash wait-mm2.sh
bash wait-offsets.sh target 4
bash consume.sh target final
bash verify-records.sh
bash verify-internal-topics.sh
```
<!-- snippet:end ch16-command-restart -->

마지막으로 대상 컨슈머는 각 파티션의 오프셋 3에서 event-010~012만 읽고 다음 위치 4를
커밋한다. 다음 명령은 두 클러스터의 12개 key/value, 파티션, 오프셋과 내부 토픽
위치를 최종 대조한다.

```bash
bash inspect.sh checkpoints
```

Kafka 4.4.0의 기본 키 파티셔너를 쓰면 매번 같은 방식으로 세 파티션에 나뉘도록
입력 키를 골랐다. 주문 금액과 event-001~012의 의미는 유지했다. 다른 파티션 수나 파티셔너에서
같은 키가 같은 파티션에 간다고 일반화하지 않는다.

## 정리와 범위

<!-- snippet:start ch16-command-cleanup -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch16-command-cleanup -->

정리는 `strimzi-ch16`, 전용 kubeconfig와 `.state`의 생성 인증서·개인키만 제거한다.
다른 kind 클러스터, Docker 이미지, 저장소 파일을 지우지 않는다. 같은 명령을 다시
실행해도 성공한다.

이 실습은 로컬 단일 노드에서 직접 관리하는 소스와 Cluster Operator가 관리하는 대상의
단방향 복제·위치 동기화 조건을 확인한다.
VM, MSK, 다중 브로커 가용성, 구버전 호환성, 실제 서비스 전환, ACL 이전 전체는
검증하지 않는다. 18장 전환 판단에는 정적 입력 파일, 파티션별 데이터, 소비 도구와
커밋 위치를 인계하며 이 실행 중 환경을 재사용하지 않는다.
