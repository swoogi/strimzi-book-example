# 5장 토픽 정책 관리 실습

이 예제는 KafkaTopic 선언, 실제 Kafka 토픽 설정, 시간 보존에 따라 달라진 메시지의
읽기 범위와 압축 뒤의 키별 최신 값을 차례로 대조한다. 이어서 거부되는 변경, 기존 Kafka 토픽의 관리
인수, 중복 관리 충돌, 관리 해제와 삭제를 확인한다. 앞 장의 클러스터나 메시지는
사용하지 않는다.

## 실행 조건

- Strimzi 1.4.0, Apache Kafka 4.4.0
- kind v0.33.0, Kubernetes v1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- macOS 실습 환경: Colima, CPU 4개, 메모리 약 8GiB
- `docker`, `kind`, `kubectl`, Bash, `mktemp`

전용 클러스터 이름은 `strimzi-ch05-topic-management`, 컨텍스트는
`kind-strimzi-ch05-topic-management`, 네임스페이스는 `kafka`다. 전용 연결 파일은
이 디렉터리의 `.kubeconfig`다. Kafka CLI는 `kafka-client` Pod 안에서 실행하므로
호스트에 Kafka나 Java를 설치하지 않는다.

단일 kind 노드에 컨트롤러 1개와 브로커 2개를 함께 배치한다. 이 구성은 토픽의 복제
계수 2와 정책 동작을 관찰하기 위한 로컬 실습 구성이다. 여러 호스트에 복제본을
분산한 가용성 검증을 뜻하지 않는다.

## 준비

저장소 루트에서 다음 명령을 실행한다.

<!-- snippet:start ch05t-input-01 -->
```bash
cd examples/ch05-topic-management
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch05-topic-management
```
<!-- snippet:end ch05t-input-01 -->

`prepare.sh`는 도구와 Docker 연결, 같은 이름의 클러스터와 기존 전용 연결 파일을
검사한다. 새 kind 클러스터에 Cluster Operator를 설치하고 Kafka 리소스와 CLI Pod를
적용한다. 이 장에서 관리할 `orders`, `order-latest`, `legacy.orders` 토픽과 입력
레코드는 만들지 않는다. 완료 메시지가 나오면 Kafka 리소스의 Ready 조건과 CLI Pod의
준비를 확인했고 Topic Operator가 실행 중이며, 세 학습 토픽은 없다는 뜻이다.

준비가 실패하면 스크립트가 표시한 Pod, PVC, 이벤트와 Operator 로그를 먼저 읽는다.
일부 환경이 남았으면 `bash cleanup.sh`로 이 장의 전용 클러스터를 정리하고 다시
시작한다. 같은 이름의 기존 클러스터나 `.kubeconfig`를 자동으로 지우거나 덮어쓰지
않는다.

## 실행 순서와 판정값

1. `manifests/topic-policies.yaml`을 적용한다. `orders`는 보존 시간이 지난 세그먼트를
   삭제하고, `order-latest`는 같은 키의 최신 값을 남기는 압축 정책을 선언한다.
   `wait-topic.sh`로 현재 generation과 observedGeneration이 일치하고 Ready가
   `True`가 될 때까지 기다린다. 이어 `topic-state.sh`로 실제 Kafka 설정을 대조한다.
2. `observe-retention.sh`를 초기 파티션 1개인 `orders`에 한 번 실행한다. 스크립트는
   만료 대상 메시지 3건을 쓰고 10초를 기다린 다음, 90초를 기준으로 earliest와
   latest offset을 반복 조회한다. 개별 Kafka 조회 시간은 이 기준 시간에 더해질 수
   있다. 둘 다 3이면 처음 3건이 Kafka의 읽기 범위에서 사라진 것이다. 이 스크립트는
   조회 전용이 아니며, 기존 offset이 있거나 파티션이
   이미 늘었으면 메시지 중복과 성공 오판을 피하려고 중단한다.
3. 곧바로 `changes/orders-grown.yaml`을 적용한다. 파티션을 1개에서 2개로 늘리면서
   관찰용 8초 보존 시간을 7일로 복구하고, 관찰용 세그먼트·파일 삭제 유예
   오버라이드는 제거해 브로커 기본값으로 되돌린다. 현재 generation과
   observedGeneration이 일치하고 Ready가 `True`가 된 뒤 새 메시지 1건을 쓰고 같은
   내용을 읽는다. 이 확인도 읽기 범위가 비어 있을 때 한 번만
   실행하며, 기존 레코드가 있으면 쓰기 전에 중단한다.
4. `order-latest`가 비어 있는지 `observe-compaction.sh empty`로 확인한다. `data/order-latest-initial.txt`에는
   키와 값을 `|`로 구분한 세 행이 있다. Kafka console producer를 **한 번만** 실행해
   세 행을 모두 보내고 `observe-compaction.sh before`에서 offset 0~2의 세 건과
   `order-001`의 과거·최신 값을 확인한다. 3초 기다린 뒤
   `data/order-latest-roll.txt`의 새 키 한 건을 보내 세그먼트를 전환한다.
   `observe-compaction.sh after`는 로그 끝 offset 4를 확인하고 최대 120초 동안
   키별 최신 세 건의 정확한 내용과 원래 offset 1·2·3을 반복 검사한다. 소비 명령의
   종료 코드뿐 아니라 처리 건수와 오류도 확인한다. 이 스크립트는 조회 전용이다.
   완료 후 `changes/order-latest-normal.yaml`을 적용해 관찰용 `segment.ms=2000`을
   제거하고 정리 비율을 0.5로 복구한다. 현재 세대의 Ready와 실제 동적 설정에서
   복구를 확인한다. 이 순서는 한 번만 실행하고 중간에 실패하면 클러스터를 새로 준비한다.
5. `changes/orders-decrease.yaml`의 파티션 감소와
   `changes/orders-replicas-one.yaml`의 복제 계수 변경을 각각 적용한다. 파티션 감소는
   지원되지 않는다. 복제 계수 변경은 이 환경에 Cruise Control이 없어 거부된다.
   `topic-state.sh`로 실제 파티션 2개와 복제 계수 2가 유지됐는지 확인한다. 각 실패
   뒤에는 `changes/orders-grown.yaml`을 다시 적용하고 현재 generation과
   observedGeneration이 같고 Ready가 `True`인지 확인한다.
6. Kafka CLI로 `legacy.orders`를 만들고 이벤트 1건을 쓴다. 실제 파티션·복제·설정을
   먼저 확인한 다음 `manifests/legacy-orders-adopt.yaml`로 KafkaTopic이 토픽을
   관리하도록 한다. 이 작업은 같은 Kafka 클러스터 안의 관리 방식만 바꾸며 다른 클러스터의
   메시지를 옮기지 않는다.
7. 같은 `spec.topicName`을 가리키는 `legacy-orders-shadow`를 적용한다. 새 리소스는
   `ResourceConflict`와 `Ready=False`가 된다. 두 리소스의 생성 시각과 조건을
   대조한 뒤 충돌 리소스만 삭제한다. 기존 소유 리소스의 현재 generation과
   observedGeneration이 같고 Ready가 `True`이며 Kafka 토픽과 메시지가 유지돼야 한다.
8. `legacy-orders-adopted`에 `strimzi.io/managed=false`를 지정한다. 현재 generation과
   observedGeneration이 같고 `Unmanaged=True`인지, finalizer가 남아 있는지 확인한 뒤
   이 KafkaTopic을 삭제한다. CR은 사라지지만 `legacy.orders`와 메시지는 남아야 한다.
9. 관리 중인 `orders` KafkaTopic의 finalizer를 확인하고 CR을 삭제한다. Topic
   Operator가 Kafka 토픽을 삭제한 뒤 finalizer를 제거하므로 CR과 실제 토픽이 모두
   사라져야 한다.

로그 압축은 비동기로 실행된다. `sleep 3`은 세그먼트 전환용이며 정리 완료 시각을
뜻하지 않는다. 압축 뒤 offset 0이 사라져도 살아남은 offset 1·2·3과 로그 끝 offset
4는 다시 매겨지지 않는다. 읽기 시작 offset이 반드시 1로 변한다고 단정하지 않는다.
`order-latest`는 압축 전용이므로 `orders`의 7일 삭제 보존 정책과 구분한다.

전체 명령은 [commands.sh](commands.sh)에 본문 순서로 정리돼 있다. 이 파일은 명령
참조용이며 통째로 실행하면 중단한다. 현재 단계의 결과를 읽고 다음 명령을 선택한다.

## 예상 결과와 실패 진단

| 단계 | KafkaTopic에서 볼 값 | 실제 Kafka에서 볼 값 |
|---|---|---|
| 정책 생성 | generation과 observedGeneration 일치, `Ready=True` | 선언한 파티션·복제 계수·정책 설정 |
| 보존 효과 | generation과 observedGeneration 일치, `Ready=True` 유지 | `orders:0:0`/`orders:0:3`에서 `orders:0:3`/`orders:0:3`으로 읽기 범위 변화 |
| 키별 압축 | 관찰용 정책을 적용한 세대와 기본 정책으로 복구한 세대가 차례로 Ready | 과거 `order-001` offset 0만 읽기 결과에서 사라지고, 최신 세 값은 원래 offset 1·2·3에 남음. 로그 끝 offset 4 |
| 파티션 감소 | `Ready=False`, `NotSupported` | 파티션 2개 유지 |
| 복제 계수 변경 | `Ready=False`, `NotSupported` | 복제 계수 2 유지 |
| 중복 관리 | 새 CR만 `Ready=False`, `ResourceConflict` | 기존 토픽과 메시지 유지 |
| 관리 해제 후 CR 삭제 | 삭제 전 `Unmanaged=True` | `legacy.orders`와 메시지 유지 |
| 관리 중 CR 삭제 | CR 삭제 완료 | `orders` 토픽이 사라짐 |

`kubectl apply`의 `created`나 `configured`는 API 서버가 선언을 저장했다는 뜻이다.
`wait-topic.sh`는 해당 세대가 처리됐는지 확인한다. 그래도 실제 Kafka 설정과 메시지의
읽기 범위는 `topic-state.sh`, offset, 소비 결과로 따로 확인해야 한다.

`wait-topic.sh`가 시간 초과되면 출력된 CR 전체에서 generation,
observedGeneration과 conditions를 확인한다. 토픽 조회가 실패하면 Kafka 리소스와 CLI
Pod가 준비됐는지, `KUBECONFIG`가 이 디렉터리의 파일인지 확인한다. 보존 관찰이
실패하면 offset 출력과 `orders`의 파티션 수를 확인한다. 기존 offset을 자동으로 지우지 않으므로
처음부터 반복하거나 메시지 전송 뒤 일부 단계가 실패해 복구해야 한다면 전용 클러스터를 정리하고
다시 준비한다.

이전 Strimzi 1.2.0 실행에서는 충돌한 KafkaTopic을 삭제한 뒤 같은 Topic Operator 프로세스에서
새 관리 CR을 곧바로 만들면, 삭제된 충돌 CR 이름을 가리키는 `ResourceConflict`가
남을 수 있다. 이 경우 실제 CR 목록과 조건, Topic Operator 로그를 함께 확인한다.
이 실습은 충돌 CR 삭제 뒤 기존 소유자와 메시지가 유지되는지, 관리 해제 뒤 CR을
삭제해도 실제 토픽과 메시지가 보존되는지까지 확인한다.

## 정리

다음 명령은 전용 kind 클러스터와 그 안의 토픽·메시지·PVC, 이 디렉터리의
`.kubeconfig`를 삭제한다. 소스 파일, 다른 kind 클러스터와 Docker 이미지 캐시는
삭제하지 않는다.

<!-- snippet:start ch05t-input-11 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch05t-input-11 -->

이미 정리한 뒤 다시 실행해도 다른 클러스터를 변경하지 않는다. 삭제에 실패하면
`.kubeconfig`를 남기므로 원인을 확인한 뒤 같은 명령으로 재시도할 수 있다.
