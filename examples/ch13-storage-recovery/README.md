# 13장 스토리지 장애와 데이터 복구 실습

이 실습에서는 먼저 파일시스템에서 브로커가 사용할 수 있는 공간이 고갈된 상황을 재현한다.
이어서 브로커의 저장소를 교체하고 남은 복제본과 다시 동기화하는 과정을 살펴본다. 각 경로에서 Pod 또는
Kafka 리소스가 Ready가 된 사실만으로 끝내지 않는다. 장애 전 승인한 주문 ID와 페이로드,
파티션의 끝 오프셋, `fulfillment` 그룹의 커밋 위치, ISR을 기준선으로 남기고 복구 뒤에
같은 범위를 대조한다.

## 실행 조건과 저장소 선택

- Strimzi 1.4.0, Apache Kafka 4.4.0, `metadataVersion: 4.4-IV2`
- kind 0.33.0, Kubernetes 1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- `docker`, `kind`, `kubectl`, `jq`, Bash

준비 전에 `jq --version`을 확인하고, 없으면
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.

전용 클러스터는 `strimzi-ch13-storage-recovery`, 네임스페이스는 `kafka`, kubeconfig는
이 디렉터리의 `.kubeconfig`다. 컨트롤러 세 개와 브로커 세 개를 분리하고, `orders`는
파티션 하나, 복제 계수 3, `min.insync.replicas=2`로 구성한다. 프로듀서는 `acks=all`을
쓴다. `acks=all`은 Kafka 브로커가 요구할 승인 조건이며, 콘솔 프로듀서를 `--sync`
모드로 바꾸거나 명령의 종료 코드가 쓰기 승인 여부를 대신하게 하지 않는다.

각 Kafka 노드는 kind control-plane 컨테이너 안의 전용 256MiB 루프/ext4 파일시스템 하나를
사용한다. 여섯 파일시스템은 처음부터 정적 PV로 연결하고, 브로커 하나를 교체할 빈
파일시스템 하나는 PV로 노출하지 않은 채 남겨 둔다. 이 구성은 호스트나 Colima·WSL의
공유 디스크를 채우지 않고 ENOSPC와 저장소 교체의 관계를 관찰하기 위한 것이다. 모든
Kafka Pod가 하나의 kind 노드에 있으므로 노드 또는 호스트 장애의 가용성을 검증하지 않는다.

PV의 반환 정책은 `Retain`이다. 브로커 교체 중 원래 PV가 `Released`가 되는 것은 실제
토픽 데이터를 보존했다는 뜻이 아니다. 새 PVC와 빈 교체 PV의 바인딩, 남아 있는
복제본의 재동기화, 주문 레코드와 소비 위치를 각각 확인해야 한다.

## 시작 상태 준비

다른 장의 클러스터나 kubeconfig를 재사용하지 않는다. 준비 스크립트는 같은 이름의
클러스터, kubeconfig 또는 실행 상태 파일을 발견하면 삭제하거나 덮어쓰지 않고 중단한다.

<!-- snippet:start ch13-input-01 -->
```bash
cd examples/ch13-storage-recovery
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch13-storage-recovery
```
<!-- snippet:end ch13-input-01 -->

준비 단계에서는 `Kafka.status`의 Operator·Kafka·메타데이터 버전과 독립 파일시스템이
정적 PV에 연결됐는지 확인한다. `orders` 토픽이 비어 있고 교체용 파일시스템은 아직
PV로 노출되지 않았는지도 확인한다. 준비가 성공한 뒤에만 다음 단계를 진행한다.

## 공간 부족을 복구하고 주문 범위를 대조하기

먼저 기준 주문을 전송하고 일부를 `fulfillment` 그룹에서 소비한다. 기준선에는 승인한
ID와 페이로드, 끝 오프셋, 커밋 위치, ISR이 함께 남아야 한다.

<!-- snippet:start ch13-input-02 -->
```bash
bash baseline.sh
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --group fulfillment
```
<!-- snippet:end ch13-input-02 -->

다음 단계는 브로커 두 개가 실제로 쓰는 전용 파일시스템에만 점유 파일을 만든다. `dd`의
1MiB 쓰기가 ENOSPC로 끝나도 그보다 작은 가용 공간이 남을 수 있다. 같은 점유 파일에
실제 파일시스템 블록 크기 단위로 이어 쓰고, 두 파일시스템 모두 `df -B1`의 가용 공간이
0인지 확인한다.
두 쓰기 단계의 원시 ENOSPC와 해당 브로커의 Kafka 로그를 보존한 뒤, 쓰기 실패를 관찰한다.
Kafka가 `No space left on device`를 직접 기록할 수도 있고, 가득 찬 볼륨에서 메모리
매핑된 로그 인덱스를 복구하다 `InternalError`로 종료할 수도 있다. 같은 브로커 로그에
두 형태가 함께 남을 수도 있다. 대기 도구는 직접 오류가 있으면 `enospc=true`로 판정한다.
직접 오류가 없고 매핑 인덱스 오류만 보이는 경우에는
점유 파일의 두 ENOSPC와 가용 공간 0, Kafka 컨테이너 재시작, OOM이 아닌 종료, 같은
브로커 로그의 `ScopedMemoryAccess`·`DirectByteBuffer` 쓰기와
`OffsetIndex.append` 또는 `TimeIndex.maybeAppend`가 짝을 이루는
`LogSegment.recover` 호출 경로, `KafkaRaftLog.createLog`,
`Fatal error during broker startup` 표지를 모두 요구한다. `InternalError` 자체를
ENOSPC errno라고 단정하지 않는다.

<!-- snippet:start ch13-input-03 -->
```bash
bash fill-broker-volumes.sh
bash trigger-disk-write.sh
bash wait-enospc.sh
```
<!-- snippet:end ch13-input-03 -->

<!-- snippet:start ch13-investigate-enospc -->
```bash
kubectl -n kafka get pod commerce-kafka-brokers-3 \
  commerce-kafka-brokers-4
{
  kubectl -n kafka logs commerce-kafka-brokers-3 \
    -c kafka --previous --tail=200 2>/dev/null || true
  kubectl -n kafka logs commerce-kafka-brokers-3 \
    -c kafka --tail=200 2>/dev/null || true
} | grep -E 'No space left on device|unsafe memory access operation'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --topic orders
bash verify-state.sh 6 3 1 data/orders-before.jsonl
```
<!-- snippet:end ch13-investigate-enospc -->

<!-- snippet:start ch13-input-04 -->
```bash
bash verify-failed-write.sh
```
<!-- snippet:end ch13-input-04 -->

Kafka CLI의 셸 종료 코드만으로 쓰기를 승인했다고 판단하지 않는다. 이 사례에서는 raw
stderr의 Kafka 거부 오류, 실패 전후 끝 오프셋, 소비 결과에 해당 고유 이벤트 ID가 없는지를
함께 확인한다. `verify-failed-write.sh`는 콘솔 프로듀서의 비동기 모드와 종료 상태를
`.state/order-1307-status.txt`에 남긴다. 해당 ID가 실제로 없다는 검증을 마치기 전에는
같은 ID를 재전송하지 않는다.

`order-1307`의 복구 뒤 입력은 같은 ID를 쓰되 실습 단계의 상태 값이
`accepted-after-retry`로 바뀐다. 따라서 동일 페이로드 재전송을 보장하는 예가 아니다.
장애 전 주문의 보존은 별도의 ID·페이로드 범위로 대조한다. 실제 업무에서 재전송하려면
원천 이벤트 내용과 중복 처리 정책을 먼저 확인해야 한다.

점유 파일만 제거해 공간을 회수한다. Kafka 로그·인덱스 파일을 직접 삭제하지 않는다.
브로커가 다시 준비되고 ISR이 회복된 뒤, 장애 전 승인된 주문과 복구 뒤 주문을 함께
대조하며 `fulfillment`의 커밋 위치와 lag를 확인한다.

`reclaim-space.sh`는 두 실습 점유 파일만 제거하고 실제 가용 공간, Kafka 컨테이너의
restartCount와 Pod Ready를 확인한다. 이 단계에서는 Pod UID를 비교하지 않는다.
`resume-after-enospc.sh`는 새 주문을 보내기 전에 기존 여섯 페이로드, 끝 오프셋 6,
커밋 3, ISR 3개를 검사한다. 그 뒤에만 `order-1307`과 `order-1308`을 보내고
오프셋 3~7을 소비해 여덟 페이로드·끝 오프셋·커밋 8·lag 0을 대조한다. 스크립트의 성공만
보지 말고 이 네 종류의 값을 읽은 뒤 다음 경로로 간다.

<!-- snippet:start ch13-input-05 -->
```bash
bash reclaim-space.sh
bash resume-after-enospc.sh
```
<!-- snippet:end ch13-input-05 -->

## 브로커 저장소를 교체하고 복제본을 다시 동기화하기

두 번째 경로에서는 Cluster Operator가 Strimzi의 노드 삭제 애너테이션을 감지해
브로커 하나의 Pod와 PVC를 삭제하고 다시 만든다. 새 PVC는 빈 교체 PV를 받는다. 원래
PV와 실제 토픽 데이터의 수명은 PV의
반환 정책과 명시적인 폐기 단계에 따라 달라진다. 이 과정은 보존된 원래 PV로 전체
클러스터를 복구하는 절차가 아니다.

교체 중에는 원래 PV가 `Released`인지, 새 PVC가 다른 UID로 만들어져 처음에는
`Pending`인지, 기존 루프 연결과 백킹 이미지를 해제한 뒤 빈 교체 PV에
`Bound`되는지를 순서대로 확인한다. 이어 새 브로커 Pod의 UID·Ready와 파티션 ISR을
확인한다. 노드 풀의 node ID와 브로커 ID 3의 등록, 교체 파일시스템의 `orders-0`
데이터도 대조한다. 이어 기준 주문과 새 주문의 ID·페이로드·오프셋, `fulfillment`의
커밋 위치와 lag를 확인한다. 리더에서 읽을 수 있다는 사실만으로 새 복제본이
동기화됐다고 판단하지 않는다.

<!-- snippet:start ch13-input-06 -->
```bash
bash record-replacement-target.sh
kubectl -n kafka annotate pod commerce-kafka-brokers-3 \
  strimzi.io/delete-pod-and-pvc=true --overwrite
bash wait-replacement-pending.sh
```
<!-- snippet:end ch13-input-06 -->

<!-- snippet:start ch13-investigate-replacement -->
```bash
pv_columns='NAME:.metadata.name,'
pv_columns+='RECLAIM:.spec.persistentVolumeReclaimPolicy,'
pv_columns+='PHASE:.status.phase'
kubectl get pv ch13-broker-3 -o "custom-columns=$pv_columns"

pvc_columns='NAME:.metadata.name,UID:.metadata.uid,'
pvc_columns+='PHASE:.status.phase,VOLUME:.spec.volumeName'
kubectl -n kafka get pvc data-0-commerce-kafka-brokers-3 \
  -o "custom-columns=$pvc_columns"
```
<!-- snippet:end ch13-investigate-replacement -->

대상은 `commerce-kafka-brokers-3` 하나다. annotation을 다른 Pod에 적용하거나 여러
Pod를 동시에 교체하지 않는다. 이 단계에서는 원래 PV가 `Released`이고 새 PVC는 이전과
다른 UID·`Pending` 상태여야 한다. 그 전에 replacement PV를 적용하면 장애가 난 저장소를
제거한 직후의 상태를 확인할 수 없다.

`discard-unavailable-volume.sh`는 기록한 브로커 3의 원래 loop 장치와 backing image만
해제하고 교체 파일시스템이 비어 있는지 확인한다. `wait-volume-replacement.sh`는
새 PVC·Pod UID, 원래 PV `Released`, replacement PV `Bound`, 유지된 node ID와 등록
브로커 ID 3, 교체 파일시스템의 실제 `orders-0`, ISR 3개와 기존 여덟
페이로드·커밋 8을 함께 검사한다.

<!-- snippet:start ch13-input-07 -->
```bash
bash discard-unavailable-volume.sh
kubectl apply -f manifests/replacement-pv.yaml
bash wait-volume-replacement.sh
```
<!-- snippet:end ch13-input-07 -->

이 결과를 읽은 뒤에만 `finalize-replacement.sh`로 `order-1309`를 보내고 offset 8의
한 건을 소비한다.

<!-- snippet:start ch13-input-08 -->
```bash
bash finalize-replacement.sh
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --group fulfillment
```
<!-- snippet:end ch13-input-08 -->

`discard-unavailable-volume.sh`는 13장에서 기록한 `broker-3` 루프 장치와 백킹
이미지만 해제한다. 빈 교체 파일시스템에 Kafka 데이터가 없음을 확인한 뒤 PV를
만든다. `wait-volume-replacement.sh`는 원래 PV의 `Released`, 새 PVC의 다른 UID와
`Pending`, 예비 PV의 `Bound`, 새 Pod·등록 브로커 ID 3·노드 ID·교체 `orders-0`
파일을 순서대로 검사한다. 이어 ISR 3개와 기존 주문 여덟 건, `finalize-replacement.sh`의
신규 `order-1309` 오프셋 8 단독 소비·커밋 9·끝 오프셋 9·lag 0을 대조한다. 새 PVC나 Pod
Ready만으로 복구를 통과시키지 않는다.

## 보존된 PV·백업·재처리의 범위

남은 복제본은 현재 클러스터 안에서 접근 가능한 레코드를 다시 동기화하는 수단이다.
백업은 정한 시점의 상태를 별도로 보관하고 복원하는 수단이며, 보존 기간이 지난 데이터나
삭제한 토픽을 복제만으로 되돌릴 수는 없다. 보존 PV에서 클러스터 전체를 복구해야 한다면
[Strimzi의 PV 기반 복구 절차](https://strimzi.io/docs/operators/1.4.0/full/deploying#proc-cluster-recovery-volume-str)의
전제 조건인 원래 리소스와 식별 정보를 확인한다. PV의 `spec.claimRef`와 PVC의
`spec.volumeName`을 정확히 대응시키고, 원래 cluster ID·선언·인증 자료를 함께 보존해야
한다. 이 실습은 그 전체 복구를 실행하거나 검증하지 않는다.

## 정리

`cleanup.sh`는 `orders` 토픽의 레코드·`fulfillment` 소비 위치를 포함한 Kafka 데이터,
Kafka 리소스와 여섯 PVC, `Retain` 정책의 일곱 PV와 전용 StorageClass를 삭제한다.
`Retain`은 PVC가 없어졌을 때 PV를 자동으로 지우지 않는 정책이며, 이 스크립트의
명시적 PV 삭제는 막지 않는다. 스크립트는 전용 노드에 기록한 loop 장치와 ext4
마운트를 해제하고 kind 클러스터를 삭제한다. 남아 있는 backing image는
노드 컨테이너 안에 있으므로 클러스터 삭제와 함께 사라진다. 마지막으로 전용
`.kubeconfig`와 `.state`의 실행 상태 파일을 지운다. 필요한 데이터와 판정 증거를
보존한 다음 명령을 한 줄씩 실행한다.

<!-- snippet:start ch13-input-09 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch13-input-09 -->

다른 kind 클러스터, Docker 이미지 캐시, 호스트의 다른 loop 장치나 파일시스템,
예제 파일은 삭제하지 않는다. 정리가 중간에 실패하면 일부 리소스가 이미 없어졌을 수
있다. 출력의 실패 단계와 `kind get clusters`, 전용 kubeconfig의 PV·PVC, 노드의
loop 장치·마운트 상태를 확인하고 원인을 해결한 뒤 `bash cleanup.sh`를 다시 실행한다.
클러스터 삭제 전에는 kubeconfig와 `.state`가 남아 재시도에 쓰인다. 클러스터가 이미
없다면 스크립트는 노드 안의 loop 상태를 다시 검사할 수 없다고 알린다.
`unset KUBECONFIG`는 정리 성공을 확인한 뒤 실행한다.

전체 명령 순서는 [commands.sh](commands.sh)에 모았다. 이 파일은 참조용이므로 통째로
실행하면 중단한다. 각 블록의 확인 결과를 읽은 뒤 다음 블록을 실행한다.
