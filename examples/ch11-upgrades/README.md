# 11장 Strimzi와 Kafka 업그레이드 실습

이 예제는 Strimzi 1.3.1과 Kafka 4.3.1로 시작해 Strimzi 1.4.0, Kafka 4.4.0,
KRaft 메타데이터 4.4-IV2 순서로 업그레이드한다. Operator·CRD와 Kafka 바이너리,
메타데이터 수준을 별도 단계로 바꾸며 `orders` 토픽의 이벤트가 계속 전송·소비되는지
확인한다. 전용 클러스터에서는 기존 Operator가 아직 지원하지 않는 Kafka 버전을 먼저 선언해
실패를 재현한다. Cluster Operator의 거부 상태와 Kafka Pod의 이름·UID·이미지를 확인한 뒤
출발 선언을 다시 적용한다.

## 실행 조건과 고정한 지원 경로

- 출발: Strimzi 1.3.1, Kafka 4.3.1, `metadataVersion: 4.3-IV0`
- 목표: Strimzi 1.4.0, Kafka 4.4.0, `metadataVersion: 4.4-IV2`
- kind 0.33.0, Kubernetes 1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- 1.4.0 검증 환경: macOS의 Colima, CPU 4개, 메모리 약 8GiB
- `docker`, `kind`, `kubectl`, `jq`, Bash, `awk`, `comm`, `cmp`, `join`, `mktemp`

준비 전에 `jq --version`을 확인하고, 없으면
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.

Strimzi의 [지원 버전 표](https://strimzi.io/downloads/)에서 1.3.1은 Kubernetes 1.32~1.37, 1.4.0은 1.32~1.37에서 시험됐다.
두 버전 모두 Kafka 4.3.1을 지원하며, 목표 1.4.0은 Kafka 4.4.0도 지원한다. 실습은
[Strimzi 1.4.0의 업그레이드 순서](https://strimzi.io/docs/operators/1.4.0/full/deploying#con-upgrade-sequence-str)에
따라 Operator, Kafka 바이너리, 메타데이터를 차례로 바꾼다.
[Kafka 4.4.0의 메타데이터 정의](https://github.com/apache/kafka/blob/4.4.0/server-common/src/main/java/org/apache/kafka/server/common/MetadataVersion.java#L125-L134)에서
4.4-IV1과 4.4-IV2는 모두 메타데이터를 변경한다. 4.4-IV2 확정 뒤에는 4.3-IV0으로 돌아갈 수 없다.

전용 클러스터는 `strimzi-ch11-upgrades`, 네임스페이스는 `kafka`, kubeconfig는 이
디렉터리의 `.kubeconfig`다. broker/controller 겸용 Kafka Pod 3개와 1Gi PVC 3개를
하나의 kind 노드에 둔다. `orders`는 파티션 3개, 복제 계수 3,
`min.insync.replicas=2`다. 이 배치는 순차 Pod 롤링과 복제 상태를 확인하는 로컬
구성이며 Kubernetes 노드 장애에 대한 가용성을 제공하지 않는다.

반복 전송 작업과 지속 실행 컨슈머는 출발 버전의 Kafka 4.3.1 클라이언트 이미지를
끝까지 사용한다. 프로듀서 Pod의 셸 루프는 이벤트마다 새
`kafka-console-producer.sh` 프로세스를 시작하고, `acks=all`과 `--sync`로 브로커
응답을 받은 뒤에만 이벤트 ID를 승인 로그에 남긴다. 실패하면 같은 ID로 재시도한다.
컨슈머 프로세스는 별도 Pod에서 계속 실행한다. 검증 스크립트는 승인된 ID의 누락·중복·
페이로드 차이, 컨슈머 그룹의 파티션별 커밋과 끝 오프셋, 두 클라이언트 Pod의 UID·재시작을
함께 검사한다.

이 로컬 실습의 완료 조건은 실패 시도 0, 최대 승인 간격 30초 이하, 각 파티션 lag 1
이하로 정했다. 최대 승인 간격에는 프로듀서 프로세스 기동, 연결과 동기 전송, 의도한
2초 대기가 함께 들어간다. 개별 전송 지연이나 하나의 장기 프로듀서 연결이 유지된 시간을
뜻하지 않는다. 장기 연결의 재연결 정책과 실제 지연 목표는 애플리케이션 클라이언트로
별도 검증한다.

## 시작 상태 준비

다른 장의 클러스터를 재사용하지 않는다. 준비 스크립트는 같은 이름의 클러스터,
kubeconfig 또는 `.state` 파일을 발견하면 중단하며 자동으로 삭제하지 않는다.

```bash
cd examples/ch11-upgrades
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch11-upgrades
```

준비는 [고정한 1.3.1 설치 파일](../common/strimzi-1.3.1/README.md)로 CRD·RBAC·Operator를
설치하고 Kafka 4.3.1 클러스터를 구성한다. `generation == observedGeneration`, `Ready=True`,
상태의 세 버전, Kafka Pod 이미지와 JAR, metadata feature, ISR 3, 이벤트 ID 대조까지
통과해야 끝난다. 이전 장의 클러스터나 데이터를 가져오지 않는다.

## 지원 조합과 API 진입 조건 확인

업그레이드를 시작하기 전에 현재 CR과 CRD가 목표 Operator의 API 조건을 만족하는지
확인한다.

```bash
kubectl -n kafka get kafka commerce-kafka -o json | jq -r \
  '[.apiVersion, .status.operatorLastSuccessfulVersion,
    .status.kafkaVersion, .status.kafkaMetadataVersion] | @tsv'
kubectl get crd -o json | jq -r \
  '.items[] | select(.spec.group | endswith("strimzi.io")) |
   [.metadata.name, (.status.storedVersions|join(","))] | @tsv'
```

예제의 모든 CR은 `kafka.strimzi.io/v1`이고, Strimzi CRD 10개의
`status.storedVersions`는 모두 `v1`이어야 한다. Strimzi 1.0보다 오래된 Operator에서
출발해 v1 이외의 저장 버전이 남아 있다면 이 실습을 계속하지 않는다. 해당 출발
버전의 공식 변환 절차로 CR을 먼저 변환하고, CRD 저장 버전이 v1인지 확인해야 한다.
CRD를 삭제해서 교체하면 그 CRD에 속한 CR과 관리 대상이 함께 삭제될 수 있다.

기본 예제에는 custom Kafka image, KafkaConnect, KafkaMirrorMaker2, 별도 플러그인이
없다. 실제 환경에서는 `Kafka.spec.kafka.image`, Connect·MirrorMaker 2의 version과
image, 인증·인가 확장, 클라이언트와 Kafka Streams 호환성을 목록으로 만들고 목표
릴리스의 변경 사항과 대조한다. 설치 YAML에 적용했던 namespace, 감시 범위, 환경 변수,
자원 변경도 새 설치 파일에 다시 반영해야 한다.

## 지원하지 않는 순서를 안전하게 거부하기

Strimzi 1.3.1이 실행 중일 때 4.4.0을 먼저 선언한다. 이 파일은 metadata를
4.3-IV0으로 유지하지만, 1.3.1의 Kafka image mapping에는 4.4.0이 없다.

```bash
kubectl -n kafka apply -f changes/kafka-too-early.yaml
bash verify-rejection.sh too-early baseline \
  UnsupportedKafkaVersionException
kubectl -n kafka apply -f manifests/kafka.yaml
bash record-state.sh recovered-1-3 1.3.1 4.3.1 4.3-IV0
bash verify-traffic.sh recovered-1-3 too-early
```

검증 스크립트는 Cluster Operator가 방금 적용한 generation을 관찰했는지 확인한 뒤
`UnsupportedKafkaVersionException`과 실제 지원 목록을 읽는다. 실패 상태에서 Kafka
Pod 이름·UID·image는 기준과 같아야 하고 새 이벤트의 승인과 소비가 계속돼야 한다.
시작 선언을 다시 적용하면 `Ready=True`와 세 버전이 출발값으로 회복돼야 한다. 오류를 숨긴 채 다음
단계로 넘어가거나 목표 Kafka image를 CR에 직접 강제하지 않는다.

## Operator와 CRD를 1.4.0으로 교체하기

처음 설치할 때와 같은 방식으로 공통 1.4.0 설치 YAML을 적용해 기존 리소스를 교체한다.

```bash
kubectl -n kafka replace -f ../common/strimzi-1.4.0/operator.yaml
bash verify-operator-upgrade.sh
```

`replace` 출력에는 CRD·RBAC·ConfigMap·Deployment가 함께 나타난다. Kubernetes의
Deployment 컨트롤러가 새 선언에 따라 Operator Pod를 교체하고, 새 Cluster Operator가 Kafka
클러스터를 조정한다. 검증은 Operator Pod UID와 image, CRD generation/resourceVersion
변경, CRD stored version, Kafka 상태를 확인한다. 이 경로에서는 Kafka version이
4.3.1로 유지돼도 operand image가
`1.3.1-kafka-4.3.1`에서 `1.4.0-kafka-4.3.1`로 바뀌므로 Kafka Pod 3개도 순서대로
교체된다. Operator Pod만 바뀌었다고 판정하면 이 롤링을 놓친다.

## Kafka 바이너리를 먼저 올리기

Kafka version만 4.4.0으로 바꾸고 metadata version은 4.3-IV0으로 유지한다.

```bash
kubectl -n kafka apply -f changes/kafka-4.4.0-binaries.yaml
bash observe-roll.sh operator-1-4 \
  quay.io/strimzi/kafka:1.4.0-kafka-4.4.0
bash verify-kafka-roll.sh kafka-4-4 operator-1-4 4.4.0 4.3-IV0
```

`observe-roll.sh`는 Pod가 하나씩 사라지고 새 이미지로 돌아오는 전이를 출력한다. 완료
시점에는 새 UID 3개, Ready Pod 3개, 4.4.0 이미지와 JAR, ISR 3을 확인한다. Kafka
상태와 기능 출력은 Kafka 바이너리가 4.4.0이지만 finalized metadata는 여전히
4.3-IV0임을 보여야 한다. 바이너리에 문제가 있다면 이때가 4.3.1로 되돌릴지
판단할 마지막 기회다. 실제 복귀 전에는 목표·현재 메타데이터 사이에 변경이
없는지 Kafka 공식 문서로 다시 확인한다.

## 메타데이터를 확정하기

Kafka 바이너리와 서비스 결과를 검토한 다음 metadata version을 4.4-IV2로 올린다.

```bash
kubectl -n kafka apply -f changes/kafka-4.4.0-metadata.yaml
bash verify-metadata-upgrade.sh
```

`status.kafkaMetadataVersion`과 broker의 `FinalizedVersionLevel`이 모두 4.4-IV2이어야
한다. 이 변경에는 Kafka Pod 교체가 없으므로 바이너리 단계와 UID가 같은지도 확인한다.
4.4-IV2는 메타데이터 변경을 포함한다. 이 단계가 끝난 뒤 4.3-IV0으로 메타데이터를 낮추거나
Kafka 4.3.1로 되돌리는 절차를 실행하지 않는다. 문제가 생기면 무조건 버전을 낮추지
말고 현재 리소스·Operator 로그·메타데이터 상태·토픽 레코드·컨슈머 그룹의 커밋 오프셋과
복구 자료를 보존해 장애 대응 절차로 전환한다.

## 실패 진단과 재실행

| 관찰 | 먼저 확인할 값 | 다음 행동 |
|---|---|---|
| `NotReady`와 지원하지 않는 버전 | generation/observedGeneration, reason, Operator image mapping | 지원되는 시작 version으로 CR을 고치고 Ready를 다시 확인한다 |
| Operator만 1.4.0이고 Kafka image 혼재 | Kafka Pod UID·image·Ready, Operator event와 로그 | 진행 중 롤링인지 시간 제한을 넘긴 정체인지 구분한다 |
| Kafka 4.4.0 image와 metadata 4.3-IV0 | status 세 필드, broker JAR, feature 출력 | 서비스 검토 구간이다. 통과한 뒤에만 metadata를 올린다 |
| 승인 이벤트의 소비 누락 | 프로듀서 실패, ISR, 컨슈머 로그, 그룹 커밋·끝 오프셋·lag | 누락 ID와 실패 시점을 남기고 원인을 해결한다 |
| metadata 4.4-IV2 뒤 회귀 요구 | Kafka 4.4 공식 metadata change 제약, 백업·복구 자료 | in-place downgrade를 중단하고 복구 또는 새 클러스터 이전을 계획한다 |

`record-state.sh`는 명령 성공 여부와 함께 Kafka generation, Ready, 실제 이미지와 JAR,
finalized metadata, ISR을 판정한다. `verify-traffic.sh`는 프로듀서 승인 집합과 컨슈머
페이로드, 중복, 파티션별 커밋을 대조한다. 이 로컬 실습에서는 각 단계에서 연속한 두 승인 로그의
간격이 최대 30초 이내여야 다음 단계로 넘어간다. 프로듀서 프로세스 기동과 2초
대기도 포함하므로 운영 SLO나 전송 지연, 모든 클라이언트의 무중단을 뜻하지 않는다.

2026-12-15 실행에서 승인·소비 ID를 Operator 교체 뒤 59건, 바이너리 교체 뒤 88건,
메타데이터 확정 뒤 90건까지 대조했다. 세 시점 모두 누락·중복·실패와 클라이언트
재시작이 없었다.

부분 실패 뒤 현재 상태를 임의로 되감지 않는다. condition, event, Operator 로그,
Kafka 상태, Pod UID·image, metadata feature, topic/ISR, 승인·소비 ID와 컨슈머 그룹의
커밋 오프셋을 먼저 보존한다. 운영 환경에서는 설치 파일의 변경 내용, CR 원본, 클라이언트·플러그인
목록, 백업과 복구 가능 범위도 업그레이드 전에 기록한다. PVC 사본만으로 일관된 Kafka
복구를 보장하지 않으며, 실제 데이터 복구는 13장의 범위다.

전체 재실험은 아래 정리 후 처음부터 실행한다. 같은 환경에서 실패 단계를 반복해
과거 condition과 이벤트를 새 실행의 근거로 섞지 않는다.

## 정리

```bash
bash cleanup.sh
unset KUBECONFIG
```

정리 스크립트는 고정한 `strimzi-ch11-upgrades` 클러스터가 전용 kubeconfig와 일치하는지
확인한 뒤 kind 클러스터와 그 안의 PVC 데이터를 삭제한다. 클러스터가 사라진 뒤에만
전용 kubeconfig와 `.state`를 지운다. 다른 kind 클러스터와 Docker image cache는
건드리지 않는다. 전체 실행 순서는 [commands.sh](commands.sh)에 모았으며 참조용이라
통째로 실행하면 exit 1로 중단한다.
