# 10장 브로커 수 변경과 재배치 실습

Cruise Control을 직접 활성화하고 브로커 3번을 추가한 뒤 제안과 실제 복제본 이동을
구분한다. 승인 전에 제안을 갱신하고 이벤트 전송과 소비 위치를 확인한다. 브로커 3번에
남은 모든 토픽의 복제본을 다른 브로커로 옮긴 뒤 KafkaNodePool의 `replicas`를 줄인다.

## 사전 조건과 사양

- 예제 저장소 전체와 Docker·kind·kubectl·Bash, Python 3.8~3.14를 준비한다.
  Python은 이동 관찰에 표준 라이브러리만 사용한다. [설치 안내](../appendix-a/README.md)와
  [장별 도구 확인](../appendix-a/README.md#장별-추가-도구)을 따른다.
- Strimzi 1.4.0, Kafka 4.4.0, kind 0.33.0, Kubernetes 1.36.4, Prometheus 3.13.1을 사용한다.
- 스크립트는 macOS 기본 Bash 3.2에서 사용할 수 있는 문법을 사용한다. macOS ARM64
  실습 환경은 Colima 4 CPU·약 8GiB다. Windows에서는 WSL2 터미널을 사용한다.
- kind 클러스터는 `strimzi-ch10-capacity`, 컨텍스트는 `kind-strimzi-ch10-capacity`,
  네임스페이스는 `kafka`이며 이 디렉터리의 `.kubeconfig`로 격리한다.
- 단일 kind 노드에서 컨트롤러 ID 2, 기존 브로커 ID 0·1, 추가 브로커 ID 3을 사용한다.
  컨트롤러 PVC는 1Gi, 브로커별 PVC는 5Gi다. 이 구성은 물리 호스트 장애 분산을 재현하지 않는다.
- 시작 상태는 Kafka 클러스터, 빈 `orders` 토픽(파티션 6개·복제 계수 2), 클라이언트,
  Prometheus다.
  Cruise Control 활성화, 입력 생성, 브로커 추가, 제안과 승인은 독자가 수행한다.
- 모델 준비에는 60초 샘플 간격과 120초 창을 사용한다. 짧은 실습의 대기 시간 조정이며
  운영 환경의 최적 수집 주기나 정확한 용량 계획값이 아니다.
- 추가 재배치에는 `replicationThrottle: 32768`(초당 32,768바이트 상한)과 브로커당
  동시 파티션 이동 10개를 설정한다. 이는 실제 복제본 이동을 연속 표본으로 관찰하기
  위한 값이며 운영 권장값이나 이동 시간 보장은 아니다.

`traffic.sh load`는 1,024바이트 합성 레코드 20,000건을 초당 500건 목표로 넣는다.
이는 제안의 토픽 데이터 이동량을 MB 단위로 드러내기 위한 제한된 부하다. 이후
관찰 도구가 `30.0`~`30.29`의 식별 가능한 값 30건을 초당 최대 2건으로 추가한다.
실습은 두 입력을 구분해 합계 20,030건, 고유 값, 전 파티션의 소비 위치와 지연을 확인한다.

## 1. 시작 상태 준비

저장소 루트에서 실행한다. 준비 스크립트는 새 kind 클러스터와 Cluster Operator·Kafka
클러스터·토픽·클라이언트·Prometheus를 만들지만 Cruise Control과 부하·재배치는
만들지 않는다.

```bash
cd examples/ch10-capacity-rebalancing
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch10-capacity
kubectl -n kafka get kafkanodepool,pods
bash inspect.sh replicas
```

준비 화면이 표시한 연결 명령을 복사해도 된다. 브로커 풀의 `NODEIDS`는 `[0,1]`이고
`orders`의 모든 `Replicas`와 `Isr`에는 0·1만 있어야 한다.

## 2. Cruise Control 활성화와 모델 입력

```bash
kubectl -n kafka apply -f manifests/kafka-cruise-control.yaml
bash wait-kafka.sh
kubectl -n kafka get pods
bash traffic.sh load
```

`Kafka` 리소스의 observedGeneration이 현재 세대와 같고 `Ready=True`이며 Cruise
Control Pod도 준비된 뒤 부하를 넣는다. `wait-kafka.sh`는 해당 Pod의 이미지가
`quay.io/strimzi/kafka:1.4.0-kafka-4.4.0`인지, 서버 파일이 `cruise-control-3.1.0.jar`인지
대조한다. 일치하지 않으면 다음 명령을 실행하기 전에 Operator의 이미지 설정을 확인한다.
목표 위반에 따른 자동 재배치(`imbalance`)는 Early Access 기능이므로 이 실습에서는
사용하지 않고 각 제안을 직접 승인한다.
`Load verified`는 전송 명령 종료만 뜻하지 않는다. 시작·종료 오프셋 합계가 0과 20,000이고
차이가 20,000인지 확인한 결과다. 중단되면 일부 레코드가 남을 수 있으므로 같은 클러스터에서
자동 재전송하지 말고 진단 후 정리하여 새로 시작한다.

## 3. 브로커 추가와 첫 제안

브로커 Pod를 추가하는 작업과 복제본을 옮기는 작업은 별개다.

```bash
kubectl -n kafka apply -f manifests/brokers-three.yaml
bash wait-broker.sh
kubectl -n kafka get kafkanodepool brokers -o yaml
bash inspect.sh replicas
```

브로커 3번과 노드 풀의 `status.nodeIds=[0,1,3]`을 함께 확인한다. 이 시점의 `orders`
배치에는 아직 3번이 없어야 한다. 이어서 추가 모드의 제안을 만든다.

```bash
kubectl -n kafka apply -f manifests/add-broker.yaml
bash wait-rebalance.sh proposal add-broker-3
bash inspect.sh proposal add-broker-3
```

대기 도구는 `KafkaRebalance` 리소스 현재 세대의 `ProposalReady`,
`monitoredPartitionsPercentage=100`,
0보다 큰 `dataToMoveMB`와 `numReplicaMovements`를 확인한다. 실제 값은 샘플과 실행마다
달라진다. `inspect.sh`가 표시하는 상태 요약과 브로커별 전후 값을 읽고 아직 실제 배치가
바뀌지 않았음을 구분한다.

첫 제안의 이동량이 0이거나 모델이 부족해 대기 명령이 실패하면 승인하지 않는다.
`bash inspect.sh proposal add-broker-3`으로 상태·관측 창을 확인하고 샘플 반영을
기다린 뒤 아래 `refresh` 명령으로 새 세션과 양수 이동량을 다시 검토한다. 반복되면
Cruise Control 로그와 입력 상태를 진단하고 전용 환경을 정리해 새로 시작한다.
WSL2에서도 첫 제안의 이동량이 0으로 표시된 실행이 있었고, 새 환경의 재시험에서는
양수 이동량을 확인한 뒤 브로커 제거까지 마쳤다.

승인 전에 `optimizationResult`에서 이동량·이동 수, 균형 점수의 전후, 용량 판정과
`provisionRecommendation`, 제외된 브로커·토픽을 확인한다. ConfigMap의
`brokerLoad.json`에서는 브로커별 `replicas`·`diskUsedMB`의 전후 변화와 CPU·네트워크
현재·예상 값을 읽는다. 유휴 관측 구간의 CPU·네트워크 rate가 0일 수 있으므로 모든
`after`가 양수여야 한다는 조건은 두지 않는다. `RIGHT_SIZED`는 입력한 용량 가정 안의
판정이다. 추가 용량 권고가 있거나 예상하지 않은 제외가 있거나 확인된 예상 부하가
변경 창의 한계를 넘으면 승인하지 않고 용량·목표·모델 기간을 다시 검토한다.

이전 Strimzi 1.2.0 실행에서는 같은 `KafkaRebalance` 리소스를 `refresh`할 때 새 제안의 상태 요약을
저장하면서 기존 ConfigMap의 `brokerLoad.json`을 유지할 수 있다. 따라서 첫 제안의
자원표를 갱신한 세션의 현재 값으로 취급하지 않는다. 이 예제는 기존 리소스와
ConfigMap 원문을 `results/`에 저장하고 소유자가 확인된 ConfigMap만 삭제한 뒤
갱신한다. 새 세션·새 ConfigMap UID·브로커 3의 복제본·디스크 증가를 함께 확인한다.
이 검사가 실패하면 승인하지 않고 저장한 상태와 Cruise Control 로그를 진단한다.

## 4. 승인 전 제안 갱신

기존 세션과 제안·ConfigMap 원문을 저장하고 `refresh`를 직접 요청한다. 준비 도구는
현재 세대 `ProposalReady`·미승인 상태와 ConfigMap 소유자 UID를 확인한 뒤 전용
ConfigMap만 삭제한다. 삭제 뒤 중단되면 원문은 `proposal_evidence` 경로에 남는다.
annotation이 먼저 사라져도 이전
`ProposalReady`와 세션이 잠시 남을 수 있으므로 새 세션과 현재 세대까지 함께 기다린다.

```bash
proposal_evidence="$PWD/results/proposals/manual-$(date +%Y%m%dT%H%M%S)" &&
  bash refresh-proposal.sh prepare "$proposal_evidence" &&
  read -r old_session < "$proposal_evidence/old-session.txt" &&
  test -n "$old_session" &&
  kubectl -n kafka annotate kafkarebalance add-broker-3 \
    strimzi.io/rebalance=refresh --overwrite &&
  bash wait-refreshed.sh "$old_session" &&
  bash refresh-proposal.sh verify "$proposal_evidence" &&
  bash inspect.sh proposal add-broker-3 &&
  bash inspect.sh replicas
```

세션 ID는 새 제안을 식별한다. 값이 바뀐 사실만으로 제안 내용이 유의미하게 달라졌다고
판정하지 않는다. `verify`는 새 ConfigMap의 UID·소유자와 브로커 3의 복제본·디스크
사용량 증가를 확인하고 원문 및 세션 연결 기록을 저장한다. CPU·네트워크 값은 읽되
유휴 구간의 0을 실패로 처리하지 않는다. 이동량·이동 개수·균형 점수·용량 판정·
제외 목록·브로커별 전후 값을 다시 검토하고 `orders`의 실제 배치는 계속 0·1인지 확인한다.

## 5. 승인과 서비스 확인

두 번째 터미널에서 다음 명령을 시작한다. 이 도구는 새 소비 그룹으로 선행 20,000건을
읽고 소비 위치가 커밋됐는지, 지연이 0인지 확인한 뒤 같은 준비·검증 도구로 제안을 다시 갱신한다. 승인
직전의 원문과 세션 연결은 `results/movement-run-1/proposal/`에 남는다. 새 그룹의 내부 토픽과 메트릭이
준비되기 전의 제안을 그대로 승인하지 않기 위한 단계다. 새 세션의 이동량이 양수이고
모델 포함률이 100%일 때에만 승인 명령을 화면에 표시한다. 첫 실행 ID는 `run-1`이며,
중단·실패하면 같은 ID의 결과나 기존 그룹을 덮어쓰지 않는다.
또한 Kafka 전체 토픽 파티션 수와 Cruise Control의 유효 파티션 수가 같고 유효한
모델 창이 한 개 이상인지를 확인한다. 모델 창이 부족하면 승인 전 단계에서 기다린다.

```bash
cd examples/ch10-capacity-rebalancing
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch10-capacity
python3 observe-movement.py run-1
```

`Ready to approve session`과 이동량이 표시되면 원래 터미널에서 아래 명령을 직접
실행한다. 그 전에 `ProposalReady`·제안 내용·모델과 `orders`의 기존 배치를 다시
검토한다. 관찰 도구는 승인 뒤 `Rebalancing` 상태에서 `orders`의 동일 파티션에 표시된
`Adding Replicas`·`Removing Replicas`를 연속해서 확인한다. 두 조회 사이에 기록된
프로듀서 ACK와 live 소비 기록의 값·토픽·파티션·오프셋이 일치하는지 대조한다.

```bash
kubectl -n kafka annotate kafkarebalance add-broker-3 \
  strimzi.io/rebalance=approve --overwrite
bash wait-rebalance.sh ready add-broker-3
bash inspect.sh replicas
bash inspect.sh metrics
```

`Ready`는 승인 요청과 구분되는 `KafkaRebalance` 현재 세대의 완료 상태다. 이 상태만으로
실제 이동과 서비스 확인을 끝내지 않는다. `orders`의 실제 `Replicas`에 3번이 있고
모든 파티션의 ISR이 2개인지 확인한다. 지표 조회에서는 브로커 3개의 `up`, 미복제 파티션,
최근 유입률을 읽는다. 이 제한된 값은 최대 처리량 측정이 아니다.

승인 뒤 `Ready`가 되지 않으면 이 장의 kubeconfig를 사용하는 터미널에서
`status.conditions`의 유형·사유·메시지를 같은 시각의 Cruise Control 로그와 대조한다.

```bash
kubectl -n kafka get kafkarebalance add-broker-3 -o yaml
kubectl -n kafka logs deploy/commerce-kafka-cruise-control --since=15m
```

- `NotReady`인데 `/add_broker` 실행 요청에 HTTP 500과 `There are already 5 active user tasks`가
  함께 찍혔다면 활성 작업 한도에 걸린 것이다. `Ready` 대기를 중단하고 `approve`를 반복하지 않는다.
  실패 로그와 `results/`를 보존하고 복제본 이동과 추가 전송이 시작됐는지 확인한다.
  WSL2 검증에서는 둘 다 시작되지 않아 클러스터를 정리하고 처음부터 다시 실습했다.
  재실행 때는 `Ready to approve session`에 나온 ID로 `UserTaskManager` 로그를 찾았다.
  해당 작업에 `removed from active tasks list`가 찍힌 뒤 현재 세대가 `ProposalReady`이고
  `status.sessionId`가 그 ID와 일치하는지 확인하고 승인했다. 고정 시간만 기다려서는
  작업이 끝났는지 알 수 없다.
- `PendingProposal`로 돌아왔다면 모델의 유효 창과 파티션 수를 확인하고 실패 로그와
  `results/`를 보존한다. 같은 클러스터에서 재시도하려면 관찰 도구가 30건 전송 전에
  멈췄고 `orders` 여섯 파티션의 끝 오프셋 합계가 20,000이며 해당 실행의
  `producer.jsonl`이 비었는지 확인한다. 하나라도 불확실하거나 전송이 시작됐다면 다시 보내지 않는다.

`PendingProposal`에서 위 조건을 모두 확인했다면 전용 클라이언트 Pod를 다시 만들어
이전 소비 프로세스를 종료하고 새 실행 ID로 기준선부터 확인한다. 모델 창이 유효하고
모델 포함률이 100%이며 새 세션의 이동량이 양수일 때만 승인한다.

```bash
kubectl -n kafka delete pod kafka-client --wait=true
kubectl -n kafka apply -f manifests/client.yaml
kubectl -n kafka wait --for=condition=Ready pod/kafka-client --timeout=180s
python3 observe-movement.py run-2
```

두 번째 터미널에 `Movement verified`가 표시된 뒤 원래 터미널에서 독립 소비를
한 번 더 확인한다. 관찰 도구의 원시 20,000건 출력은 이 예제의 ignored `results/`
아래에 남으며, 요약에는 30건의 ACK·소비 값과 표본·해시만 기록한다. 실패하면
이동 중 상태·토픽 끝 위치를 먼저 확인하고 같은 명령을 반복해 30건을 추가하지 않는다.

```bash
bash traffic.sh consume scale-up
```

도구는 합계 20,030건을 읽고 `30.0`~`30.29`의 30개 값을 각각 한 번 확인한다.
이어 소비 그룹의 파티션 6개와 지연 합계 0을 표시한다. 이전 실행의
레코드나 다른 프로듀서가 섞이면 고정 합계를 성공으로 오인하지 않고 중단한다.

## 6. 브로커를 비운 뒤 축소

현재 3번 브로커에는 복제본이 있으므로 다음 안전 판정은 `BLOCKED`를 출력하고 0이 아닌
종료 코드로 끝나야 한다. 예상된 차단을 실제 비우기 성공과 구분한다.

```bash
bash verify-broker-empty.sh 3
```

제거 제안을 만들고 승인한다.

```bash
kubectl -n kafka apply -f manifests/remove-broker.yaml
bash wait-rebalance.sh proposal remove-broker-3
bash inspect.sh proposal remove-broker-3
kubectl -n kafka annotate kafkarebalance remove-broker-3 \
  strimzi.io/rebalance=approve --overwrite
bash wait-rebalance.sh ready remove-broker-3
bash verify-broker-empty.sh 3
```

두 번째 안전 판정은 사용자 토픽과 Cruise Control·소비 그룹의 내부 토픽을 포함한
전체 `kafka-topics.sh --describe` 결과를 검사한다. `Replicas`와 `Isr` 어디에도 3번이
없고, 각 파티션의 ISR 수가 복제본 수와 같고, 추가·제거 중인 복제본도 없을 때만
`PASS`와 종료 코드 0을 반환한다. 이 판정을 통과한 뒤에만 KafkaNodePool의
`replicas`를 줄인다.

```bash
kubectl -n kafka annotate kafkanodepool brokers \
  strimzi.io/remove-node-ids='[3]' --overwrite
kubectl -n kafka apply -f manifests/brokers.yaml
bash wait-broker-removed.sh 3
kubectl -n kafka get kafkanodepool,pods,pvc
bash inspect.sh replicas
bash traffic.sh roundtrip post-scale
```

대기 도구는 노드 풀의 현재 `nodeIds=[0,1]`을 확인한다. 선언한 브로커 수와 준비된 브로커 수가
모두 2이고 3번 Pod가 없는지도 확인한다. 또한 `Kafka` 리소스의 observedGeneration이 현재 세대와 같고 `Ready=True`인지
확인한다. 마지막으로 축소 뒤 고유 이벤트 1건을 추가하고 같은 내용이 정확히 1건인지 확인한다.
새 소비 그룹의 위치가 전체 20,031건을 읽은 결과와 맞는지, 파티션 6개의 지연 합계가 0인지도 확인한다.
`deleteClaim: false`이므로 3번 PVC는 kind 클러스터를 정리하기 전까지 남을 수 있다.

진행 중 재배치에는 `strimzi.io/rebalance=stop`을 사용할 수 있다. stop은 현재 이동
묶음을 마친 뒤 중지하며 이미 끝난 이동을 원복하지 않는다. 작은 단일 노드 실습에서는
중지 시점을 안정적으로 확보하기 어려워 기본 실행에 넣지 않았고, 승인 전 refresh 경로를
실제로 검증한다.

## 7. 환경 정리

두 번째 터미널의 입력과 원래 터미널의 소비가 모두 끝난 뒤 실행한다. 전용 kind
클러스터 안의 PVC와 Prometheus 시계열도 함께 삭제된다.

```bash
bash cleanup.sh
unset KUBECONFIG
```

준비·입력·승인·축소가 실패하거나 중단되면 일부 상태가 남을 수 있다. 전용 kubeconfig로
리소스와 이벤트를 확인하고 원인을 진단한다. 새 전체 실행이 필요하면 `cleanup.sh`로 이
실습 클러스터만 정리한 뒤 준비부터 다시 시작한다. cleanup은 이미 정리된 상태에서도
다른 클러스터를 변경하지 않으며, 실패하면 재시도할 수 있도록 전용 kubeconfig를 남긴다.
