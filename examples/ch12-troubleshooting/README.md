# 12장 Operator와 Kafka 장애 진단 실습

이 실습은 새 선언 미반영, Pending Pod, 컨테이너 반복 재시작, 큰 레코드 쓰기 실패의
네 증상에서 조사 계층을 좁힌다. 독자가 직접 장애를 재현하므로 명령을 보면
원인을 짐작할 수 있다. 변경 파일의 이름이나 내용을 진단 근거로 삼지 않고, 실행 뒤 첫 증상부터
상태·이벤트·로그·Kafka 결과를 연결한다. 리소스가 다시 준비된 상태와 실제 주문 이벤트의
전달 결과는 별도로 확인한다.

## 실행 조건과 시작 상태

- Strimzi 1.4.0, Apache Kafka 4.4.0, `metadataVersion: 4.4-IV2`
- kind 0.33.0, Kubernetes 1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- macOS ARM64의 Colima 구성 예시로 CPU 4개와 메모리 약 8GiB를 사용한다.
- `docker`, `kind`, `kubectl`, `jq`, Bash, `awk`, `comm`, `cmp`, `grep`,
  `head`, `tr`, `wc`, `mktemp`

준비 전에 `jq --version`을 확인하고, 없으면
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.

전용 클러스터는 `strimzi-ch12-troubleshooting`, 네임스페이스는 `kafka`, kubeconfig는
이 디렉터리의 `.kubeconfig`다. 하나의 kind 노드에 컨트롤러와 브로커 역할을 겸하는
Kafka Pod 세 개를 둔다. `stable` 노드 풀에 두 개, `diagnostic` 노드 풀에 한 개가
속한다. 이 배치는 KRaft 쿼럼과 한 Pod의 배치 실패를 분리해 관찰하는 로컬 구성이며,
세 Pod가 하나의 Kubernetes 노드에 있으므로 호스트나 노드 장애의 가용성을 검증하지 않는다.

`orders`와 `priority-orders`는 모두 파티션 1개, 복제 계수 2다. `orders`에는 소형 주문
이벤트가 계속 흐른다. 프로듀서는 `acks=all`, `--sync`, 무압축으로 전송 결과를 받은
뒤 `ACK`를 남긴다. 실패하면 같은 ID를 셸 반복문에서 다시 시도하고 `RETRY`를 남긴다.
`verify-traffic.sh`는 승인 ID와 소비한 ID·페이로드, 중복과 누락, 컨슈머 그룹의
커밋·끝 오프셋·lag를 대조한다. Kafka 클라이언트 내부 재시도와 셸의 다음 시도는
같은 동작이 아니다.

`priority-orders`는 큰 우선 주문 한 건을 별도로 시험한다. 정상 토픽 한도는 4096바이트다.
실패 사례에서는 256바이트로 낮춘 뒤 1024자의 padding을 포함한 1111바이트 입력을
보낸다. 클라이언트 `max.request.size`는 1048576바이트이고 압축을 끄므로 클라이언트
상한보다 작은 비압축 레코드 배치를 브로커의 토픽 한도에서 거부하는지를 구분할 수 있다.
정확한 레코드 배치 크기는 페이로드에 프로토콜 오버헤드가 더해지므로 페이로드 바이트만을
토픽 한도와 같은 값으로 간주하지 않는다.

## 시작 상태 준비

다른 장의 클러스터를 재사용하지 않는다. 준비 스크립트는 같은 이름의 클러스터,
kubeconfig 또는 실행 상태 파일을 발견하면 중단하며 자동으로 삭제하지 않는다.

```bash
cd examples/ch12-troubleshooting
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch12-troubleshooting
```

준비가 끝나면 Kafka Pod 3개, Kafka와 두 KafkaTopic, 관찰용 클라이언트가 준비된다.
`orders`의 승인·소비 이벤트가 최소 3건 이상 일치하고 중복·누락·페이로드 차이가 없으며,
컨슈머 그룹의 커밋과 끝 오프셋이 같고 lag가 0이어야 한다. `.state/traffic-baseline`
에는 이 기준선의 원시 프로듀서·컨슈머 로그와 비교 결과가 남는다.

`snapshot.sh LABEL`은 Kafka·KafkaNodePool·KafkaTopic·StrimziPodSet, Pod 상태,
Service·EndpointSlice, 이벤트와 Operator·클라이언트 로그, 실제 토픽 설정과 offset을
`.state/snapshots/LABEL`에 저장한다. Kubernetes 리소스나 메시지는 바꾸지 않는다.
같은 label의 스냅샷이 이미 있으면 덮어쓰지 않고 중단한다.

각 사례는 다음 순서로 진행한다.

1. 장애 재현 블록을 실행한 뒤, 바로 아래의 첫 증상만 사건 기록으로 옮긴다.
2. 다음 조회에서 기대하는 두 결과와 각 결과가 가리킬 조사 갈래를 먼저 적는다.
3. 직접 조회한 필드를 보고 어떤 가설을 뒷받침하거나 배제할 수 있는지 판단한다.
4. `verify-*.sh`로 같은 필드와 새 주문의 전달 결과를 검산한 뒤 원인을 고친다.

검증 스크립트의 요약은 원인 판단을 대신하지 않는다. 직접 조회와 예상이 다르면 스크립트
문구에 맞추지 말고 실제 condition·event·로그와 Kafka 결과를 기준으로 갈래를 다시 고른다.

## 사례 A: 최신 선언을 보았지만 조정하지 못할 때

다음 명령은 장애 재현 준비로, 실습 전용 네임스페이스에서 Cluster Operator의
namespaced RoleBinding 하나만 제거하고 `log.retention.hours: 2`를 요청한다. 실행 뒤
첫 증상은 “기존 Kafka와 주문 전달은 유지되지만 새 보존 설정이 실제 브로커에 보이지 않고
Kafka condition은 `NotReady`”다. 실제 원인 판정은 현재 권한·condition·Operator 로그가
같은 대상을 가리킬 때 내린다.

```bash
kubectl -n kafka delete rolebinding strimzi-cluster-operator
kubectl -n kafka apply -f changes/kafka-retention-change.yaml
kubectl -n kafka wait kafka/commerce-kafka \
  --for=condition=NotReady --timeout=180s
```

먼저 generation과 condition을 확인한다. 이 사례에서는 generation과
observedGeneration이 같으므로 Cluster Operator는 최신 선언을 관찰했다. 그러나
`reason=CompletionException`이고 message에는
`strimzi-cluster-operator` 서비스 계정이 별개의 대상인
`commerce-kafka-cluster-operator` 서비스 계정을 GET하지 못한 `Forbidden`이 나타난다.
generation 수렴만으로 조정 성공을 판정할 수 없다.

```bash
kubectl -n kafka get kafka commerce-kafka -o json | jq \
  '{generation:.metadata.generation,
    observedGeneration:.status.observedGeneration,
    conditions:.status.conditions}'
kubectl --context kind-strimzi-ch12-troubleshooting auth can-i \
  get serviceaccounts/commerce-kafka-cluster-operator \
  --as=system:serviceaccount:kafka:strimzi-cluster-operator -n kafka || true
kubectl -n kafka logs deployment/strimzi-cluster-operator --since=10m | \
  grep -F 'serviceaccounts "commerce-kafka-cluster-operator" is forbidden'
bash verify-rbac-failure.sh
bash verify-recovery.sh baseline rbac-during
```

권한 조회의 `no`, Kafka condition과 최근 Operator 로그의 같은 대상·요청 주체·GET·403이
RBAC 가설을 지지한다. 직접 조회의 `|| true`는 예상되는 `no`의 종료 코드 1에도 뒤의
조사를 계속하기 위한 것이다. API 조회 오류는 권한 거부로 해석하지 않으며, 뒤의
`verify-rbac-failure.sh`가 정확한 `no`·종료 코드와 상태·로그를 다시 확인한다.
Kafka Pod가 모두 Running이고 `rbac-during`의 새 주문 이벤트도
정확히 소비되므로 현재 클라이언트에서 `orders` 토픽까지의 경로와 Kafka 프로세스가
모두 중단됐다는 가설은 배제한다.
`verify-rbac-failure.sh`는 실제 브로커 설정에 요청한 값이 아직 없다는 점도 확인한다.

`observedGeneration`이 뒤처지고 Operator가 이 리소스를 처리한 흔적이 없다면 감시 범위와
Operator 상태를 먼저 조사한다. 두 generation이 같고 `Ready=True`인데 실제 설정만
다르면 권한 문제로 확정하지 않고 적용 대상과 Kafka의 실제 동적 설정을 대조한다.

RoleBinding을 제공 파일로 복원한다. annotation 변경은 Cluster Operator의 watch event를
발생시켜 현재 Kafka 선언을 다시 조정하게 한다. Pod 재시작 자체를 원인 조치로 삼지 않는다.

```bash
kubectl -n kafka apply -f changes/cluster-operator-rbac.yaml
kubectl -n kafka annotate kafka commerce-kafka \
  diagnostics.example.com/reconcile=rbac-recovery --overwrite
bash verify-rbac-recovery.sh
bash verify-recovery.sh rbac-during rbac-recovered
```

완료 조건은 권한 조회 `yes`, Kafka의 현재 generation과 `Ready=True`, 세 브로커의 실제
`log.retention.hours=2`, 그리고 복원 뒤 새 주문 이벤트의 누락·중복 없는 소비다.

## 사례 B: 컨테이너가 시작되기 전에 배치가 막힐 때

`diagnostic` Pod의 UID를 기록한 뒤 해당 노드 풀에 required node affinity를 적용한다.
`wait-pending.sh`는 이름이 같고 UID가 달라진 Pod가 `Pending`이고 `PodScheduled=False`,
`reason=Unschedulable`일 때까지 기다린다. 시간이 초과되거나 조회가 실패하면 대기 출력과
현재 Pod 상태를 확인한다.

```bash
before_uid=$(kubectl -n kafka get pod commerce-kafka-diagnostic-2 \
  -o jsonpath='{.metadata.uid}') && \
  test -n "$before_uid" && \
  kubectl -n kafka apply -f changes/node-pool-unschedulable.yaml && \
  bash wait-pending.sh "$before_uid"
```

대기가 성공하면 “기존 두 Kafka Pod와 작은 주문 전달은 유지되지만 새 diagnostic Pod
하나는 Pending”이라는 증상을 조사한다. 대기 출력의 새 UID와 대상 Pod의 UID를 대조한 뒤
실제 Pod spec과 scheduler 증거가 같은 배치 조건을 가리키는지 확인한다.

```bash
kubectl -n kafka get pod commerce-kafka-diagnostic-2 -o json | jq \
  '{uid:.metadata.uid,phase:.status.phase,nodeName:.spec.nodeName,
    conditions:.status.conditions,containerStatuses:.status.containerStatuses}'
kubectl -n kafka describe pod commerce-kafka-diagnostic-2
kubectl get node strimzi-ch12-troubleshooting-control-plane --show-labels
bash verify-pending.sh
bash verify-recovery.sh rbac-recovered pending
```

대상 Pod는 `Pending`이고 nodeName이 없으며 `PodScheduled=False`,
`reason=Unschedulable`이다. FailedScheduling 이벤트는 node affinity/selector 불일치를
가리킨다. containerStatuses와 lastState가 없고 restart count도 0이므로 프로세스 시작
오류, CrashLoopBackOff와 OOMKilled 가설은 이 증상에 맞지 않는다. 노드 풀의
generation과 observedGeneration은 장애 시점에 다를 수 있다. 원하는 affinity가
StrimziPodSet과 실제 Pending Pod에 반영됐는지, scheduler condition과 event가 같은
원인을 가리키는지 함께 판정한다.

Pod가 이미 스케줄됐고 restart count가 증가했다면 last state와 이전 로그로 이동한다.
대상 Pod가 만들어지지 않았다면 NodePool과 StrimziPodSet의 조정 상태를 먼저 본다. 이
사례에서 OOM·CrashLoop를 배제하는 범위는 아직 시작되지 않은 이 Pod의 현재 증상뿐이며, 사례 D에서 반복 재시작을 따로 만든다.

이 실습에서는 배치 요구가 맞고 노드 레이블이 누락됐다고 판단해 노드를 수정한다.
실제 환경에서는 노드의 역할과 레이블 관리 주체를 확인한 뒤 선언과 노드 중 어느 쪽이
틀렸는지 결정해야 한다.

```bash
kubectl label node strimzi-ch12-troubleshooting-control-plane \
  diagnostics.example.com/kafka=enabled
bash verify-pending-recovery.sh
bash verify-recovery.sh pending placement-recovered
```

대기 중이던 Pod가 같은 UID를 유지한 채 해당 노드에 배치되고 Kafka Pod 3개가 Ready가 되어야 한다.
`orders`는 복제 계수 2와 minISR 1이다. 이 실행에서는 복제 할당 `2,0` 중 브로커 2가
빠지고 ISR `0`이 남아 새 이벤트가 전달됐다. 브로커 0이 일시 중단되면 파티션의 읽기와
쓰기가 멈출 수 있다. 브로커가 복제본을 보존한 상태로 다시 기동하면 서비스를 재개할 수
있다. 이 복제본을 영구적으로 잃으면 브로커 2에 복제되지 않은 레코드가 유실될 수 있다.

## 사례 D: Pod가 배치됐지만 컨테이너가 반복 재시작할 때

사례 B 복구 뒤 진단 풀의 메모리 한도를 JVM 힙(`-Xmx256m`)과 힙 밖 메모리를 담기에 부족한
300Mi로 낮춘다. 힙의 `OutOfMemoryError`가 아니라 컨테이너 `OOMKilled`를 만드는 변경이다.

```bash
kubectl -n kafka patch kafkanodepool diagnostic --type=merge -p \
  '{"spec":{"resources":{"requests":{"memory":"200Mi"},
    "limits":{"memory":"300Mi"}}}}'
bash wait-oom-restarts.sh
```

대기 스크립트는 300Mi가 적용된 진단 Pod에서 `kafka` 컨테이너의 재시작 횟수가 3 이상일
때까지만 기다린다. 새 Pod가 나타난 직후 첫 종료가 기록되기 전에 상태를 조회하는 일을
피하려고 기다린다. 스크립트는 종료 원인을 표시하지 않는다. 시간 초과 또는 API 오류면 중단하고 현재
Pod 상태를 확인한다. 이어서 대기 출력과 Pod UID를 대조하고 직전 종료 이유·코드와 이전
로그를 직접 읽는다.
`OOMKilled`·137이면 컨테이너 메모리 한도를, JVM 오류 등 다른 결과면 해당 종료 로그를
우선 조사한다. `CrashLoopBackOff`나 재시작 횟수만으로 원인을 확정하지 않는다.

```bash
kubectl -n kafka get pod commerce-kafka-diagnostic-2 -o json | jq \
  '. as $pod | .status.containerStatuses[] |
   select(.name=="kafka") |
   {pod_uid:$pod.metadata.uid,restartCount,state,lastState}'
kubectl -n kafka logs commerce-kafka-diagnostic-2 -c kafka \
  --previous --tail=3
```

직접 조회가 `OOMKilled`·137을 가리키면 검산 스크립트를 실행한다. 이 스크립트는
300Mi·반복 종료·이전 로그의 `OutOfMemoryError` 건수, `stable` Pod의 재시작과
`orders` ISR을 대조한다. 컨테이너가 JVM 오류를 남기기 전에 종료될 수 있으므로 이전
로그에 OOM 문구가 없다는 사실만으로 OOM을 배제하지 않는다. Kafka CR의 `NotReady`는
Operator가 Pod 준비를 기다리다 실패한 뒤에 나타날 수 있으므로 검산 뒤 별도로 기다린다.

```bash
bash verify-oom.sh
kubectl -n kafka wait kafka/commerce-kafka \
  --for=condition=NotReady --timeout=600s
kubectl -n kafka get kafka commerce-kafka -o json | jq \
  '[.status.conditions[] | {type,status,reason}]'
```

반복 재시작 직후 CR은 아직 `Ready`일 수 있고, Operator의 롤링이 Pod 준비를 기다리다 실패하면
`NotReady`(`FatalProblem`)가 된다. 한도를 되돌리고 복구를 확인한다.

```bash
kubectl -n kafka patch kafkanodepool diagnostic --type=merge -p \
  '{"spec":{"resources":{"requests":{"memory":"384Mi"},
    "limits":{"memory":"640Mi"}}}}'
bash verify-oom-recovery.sh
bash verify-recovery.sh placement-recovered oom-recovered
```

새 Pod의 한도 640Mi와 재시작 0, `Kafka` CR `Ready`, `orders` ISR 2, 새 이벤트의 누락·중복
없음을 함께 요구한다. 이 변경은 힙·컨테이너 메모리 설계의 권장값이 아니다.

## 사례 C: Kafka는 준비됐지만 특정 요청만 실패할 때

다음 명령은 장애 재현 준비로 `priority-orders`의 `max.message.bytes`를 256으로 낮춘다.
실행 뒤 첫 증상은 “Kafka·Pod·Service와 소형 `orders` 전달은 정상인데 큰 이벤트만
거부됨”이다. 클라이언트가 브로커·토픽 메타데이터를 읽을 수 있는지 확인하고, 실제
토픽 설정과 실패 요청의 브로커 오류·오프셋을 대조한다.

```bash
kubectl -n kafka apply -f changes/topic-message-limit.yaml
bash verify-topic-config.sh 256
kubectl -n kafka get endpointslice \
  -l kubernetes.io/service-name=commerce-kafka-kafka-bootstrap
```

KafkaTopic의 현재 generation을 Topic Operator가 관찰했고 `Ready=True`인지와 실제 Kafka
토픽의 `max.message.bytes`가 256인지 각각 대조한다. EndpointSlice에는 정상 브로커
백엔드가 남아 있어야 한다.
EndpointSlice가 비었거나 메타데이터 조회가 실패하면 크기 비교로 건너뛰지 않고 접속 경로를
조사한다. 인증·권한 오류가 나타나도 같은 토픽 정책 문제로 묶지 않는다.
다음 단발 전송은 자동 재시도하지 않으며 stdout·stderr,
페이로드와 전후 오프셋을 `.state/large-rejected`에 보존한다. `||`로 전송 명령의
종료 상태를 받아 1일 때 이후 검증을 실행한다.

```bash
rejected_exit=0
bash send-large-order.sh diagnostic-priority-000001 rejected || rejected_exit=$?
echo "rejected_exit=$rejected_exit"
test "$rejected_exit" -eq 1 && \
  before=$(awk -F= '$1=="before_offset" {print $2}' \
    .state/large-rejected/result.txt) && \
  bash verify-large-message.sh diagnostic-priority-000001 "$before" 0 && \
  bash verify-recovery.sh oom-recovered message-limit-active
```

쓰기 실패를 확인하려면 `RecordTooLargeException`, 종료 상태 1, offset 변화 0, 해당 ID 0건이
모두 관찰돼야 한다. 별도 `orders`에 새 소형 이벤트가 계속 도착하므로 이 클라이언트의 현재
접속 경로가 통과했고 Kafka 전체가 멈추지 않았음을 확인해 `priority-orders`의 요청별
정책으로 범위를 좁힌다.

정상 토픽 선언을 복원하고 실패 때 없었던 같은 ID를 한 번 다시 보낸다.

```bash
kubectl -n kafka apply -f manifests/priority-topic.yaml
bash verify-topic-config.sh 4096
bash send-large-order.sh diagnostic-priority-000001 recovered
before=$(awk -F= '$1=="before_offset" {print $2}' \
  .state/large-recovered/result.txt)
bash verify-large-message.sh diagnostic-priority-000001 "$before" 1
bash verify-recovery.sh message-limit-active message-limit-recovered
```

실제 토픽 한도가 4096으로 돌아오고 단발 전송의 종료 상태가 0, 오프셋이 1 증가하며
같은 ID와 페이로드가 정확히 한 번 소비돼야 서비스 복구가 끝난다.

## 진단 자료와 재실행

조회·검증 스크립트는 Kubernetes 리소스를 변경하지 않는다. `verify-recovery.sh`는
직전 label에 기록된 승인 내역과 비교해 새 ACK가 적어도 한 건 있어야 통과한다. 또 새 ID·페이로드가
정확히 소비됐는지 확인한다. 과거 3건이 맞았다는 이유로 새 복구를 성공 처리하지 않는다.

`verify-rbac-failure.sh`, `verify-pending.sh`, `verify-topic-config.sh`도 직접 조회한
condition·event·권한·실제 설정을 fail-closed 방식으로 다시 비교한다. 이 도구가 성공한
사실만 기록하지 말고, 바로 앞에서 어떤 필드를 읽어 어떤 다른 갈래를 뒤로 미뤘는지 함께
남긴다.

`send-large-order.sh`와 snapshot·traffic label은 기존 결과를 덮어쓰지 않는다. 같은
사례를 다시 실행하려면 새 고유 ID와 결과 label을 사용하고, 추가된 메시지와 offset을
별도 실행으로 판정한다. 실패한 변경을 자동으로 재시도하거나 리소스를 삭제하지 않는다.
전체 재실험은 정리 후 새 환경에서 시작한다.

사례 D는 메모리 한도를 낮춰 실제 컨테이너 OOM과 반복 재시작을 만든다. OOM을
조사할 때는 container의 현재 state와 restart count,
`lastState.terminated.reason=OOMKilled`, 종료 코드와 `--previous` 로그를 함께 확인한다. 단순 Pod 삭제나 프로세스 강제 종료를 OOM 증거로 사용하지 않는다.
스토리지 고갈·볼륨 상실과 데이터 복구는 13장의 범위다.

## 정리

```bash
bash cleanup.sh
unset KUBECONFIG
```

정리 스크립트는 고정한 `strimzi-ch12-troubleshooting` 클러스터가 전용 kubeconfig와
일치하는지 확인한 뒤 해당 클러스터와 그 안의 PVC, PVC에 저장된 토픽 로그와 KRaft
메타데이터를 삭제한다. 클러스터가
사라진 뒤에만 전용 kubeconfig와 `.state`를 지운다. 다른 kind 클러스터와 Docker image
cache는 건드리지 않는다. 전체 명령 순서는 [commands.sh](commands.sh)에 모았으며
참조용이므로 통째로 실행하면 exit 1로 중단한다.
