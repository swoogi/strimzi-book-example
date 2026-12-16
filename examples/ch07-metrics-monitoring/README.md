# 7장 메트릭과 모니터링 구성 실습

이 예제는 Strimzi의 메트릭 노출 선언에서 시작해 Prometheus 수집과 Grafana 표시까지
연결한다. Kafka·Cluster Operator·컨슈머 그룹과 브로커 PVC의 실제 값을 확인하고,
값 0과 시계열 부재, 수집 실패를 구분한다.

## 실행 조건과 시작 상태

- Strimzi 1.4.0, Apache Kafka 4.4.0, 메타데이터 `4.4-IV2`
- kind 0.33.0, Kubernetes 1.36.4 고정 노드 이미지
- Prometheus 3.13.1, kube-state-metrics 2.20.0, Grafana 13.2.1
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- macOS 환경 예시: Colima, CPU 4개, 메모리 약 8GiB
- `docker`, `kind`, `kubectl`, Bash, `jq`

Kafka CLI의 lag를 Prometheus와 Grafana 데이터 소스에서 조회한 값과 대조한다. 두 브로커 PVC의 정확한 파일시스템 수치는 API와 `df`로 확인한다.

`jq`는 Prometheus와 Grafana의 JSON 응답이 성공인지, 벡터 표본이 하나인지 확인하는 데
사용한다. `jq --version`으로 먼저 확인하고 OS별 설치는
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
검증 환경은 `jq-1.7.1-apple`을 사용했다.

전용 클러스터 이름은 `strimzi-ch07-metrics-monitoring`, 컨텍스트는
`kind-strimzi-ch07-metrics-monitoring`, Kafka 네임스페이스는 `kafka`다. 연결 파일은
이 디렉터리의 `.kubeconfig`다. Kafka CLI와 HTTP 조회는 `kafka-client` Pod 안에서
실행한다.

단일 kind 노드에 컨트롤러 1개와 브로커 2개를 배치한다. `orders`는 파티션 1개,
복제 계수 2다. 각 Kafka 노드는 독립된 1GiB ext4 파일시스템을 static local PV로
사용한다. 브로커별 PVC 통계를 실제 파일시스템과 비교하기 위한 실습 구성이다. 단일
Kubernetes 노드이므로 호스트 장애 가용성을 검증하는 환경은 아니다.

`prepare.sh`는 Kafka, 빈 `orders` 토픽, CLI Pod와 세 개의 전용 local PV까지만 만든다.
Kafka JMX 메트릭, Extra Metrics, Prometheus, Grafana, 모니터링용 입력은 만들지 않는다.

<!-- snippet:start ch07m-input-01 -->
```bash
cd examples/ch07-metrics-monitoring
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch07-metrics-monitoring
```
<!-- snippet:end ch07m-input-01 -->

같은 이름의 클러스터나 전용 kubeconfig가 있으면 준비 스크립트는 기존 대상을
재사용하거나 삭제하지 않고 중단한다. 준비 중 실패했다면 원인을 확인한 뒤
`bash cleanup.sh`로 이 장의 전용 자원만 정리한다.

## 실행 순서와 판정값

1. `kafka-metrics` ConfigMap과 `changes/kafka-metrics.yaml`을 적용한다. Kafka는 JMX
   Prometheus Exporter를 사용한다. Extra Metrics는 토픽 이름이 `orders`이고 그룹 이름이
   `delivery`일 때만 lag 시계열을 만든다. 두 이름 모두 전체가 일치해야 한다. `spec.extraMetrics`의
   `prometheusEndpoint: {}`로 수집 포트를 연다. 메모리 요청량은 256Mi, 상한은 512Mi다.
   그룹에 활성 멤버가 없어도 커밋이 남아 있으면 lag를 계산한다. Kafka 리소스의 현재 generation과 `observedGeneration`이 같고 `Ready=True`인지
   확인한 뒤 두 브로커의 9404에서 대표 JMX 지표가 실제 노출되는지 확인한다.
2. `install-monitoring.sh`가 Prometheus, kube-state-metrics, Grafana, 의도적으로 실패하는
   수집 대상과 local-path 비교 PVC를 만든다. Cluster Operator와 Extra Metrics의
   엔드포인트에서 각자 지표 계열이 보이는지 확인한다.
3. `generate-observation-data.sh`는 한 번만 실행하는 쓰기 단계다. 고유 주문 이벤트 3건을
   입력하고 `delivery` 그룹이 첫 레코드만 소비·커밋한다. 실제 group 상태가 current
   offset 1, log end offset 3, lag 2가 되어야 성공한다. 입력 뒤 부분 실패했다면 중복
   실행하지 말고 전용 환경을 새로 시작한다.
4. `verify-metrics.sh`는 예상한 정상 수집 대상 8개, `delivery` lag 2, 복제본 부족 파티션 0,
   Cluster Operator 조정 지표를 확인한다. Prometheus API 요청이 성공했고 벡터에
   유한한 숫자 표본이 하나만 있는지 확인하므로 시계열 부재를 숫자 0으로 바꾸지 않는다.
5. `verify-states.sh`는 네 상태를 비교한다. 설정하지 않은 job은 시계열이 없고,
   의도한 실패 수집 대상은 `up=0`이며, 정상 JMX 지표의 0은 실제 표본이다. 이 실습의
   local-path 비교 PVC는 Bound 상태이고 Pod에 연결돼 있지만 kubelet 볼륨 통계 시계열이 없다.
6. `verify-storage.sh`는 두 브로커의 Pod→PVC→PV→노드 local path를 연결한다. 각 PVC의
   capacity·used·available과 inode total·used·free 여섯 시계열을 브로커 컨테이너의
   `df` 표본과 대조한다. Kafka의 백그라운드 파일 변경과 kubelet·Prometheus 수집 시차가
   있으므로 PVC마다 180초를 기준으로 반복 조회하고, Prometheus 값이 그동안 관찰한 한 `df`
   스냅샷과 여섯 값 모두 정확히 일치해야 성공한다. 개별 API와 명령 시간은 별도다.
7. `verify-grafana.sh`는 Grafana 상태와 대시보드 정의, Prometheus 데이터 소스를
   구조적으로 확인한다. 같은 시각의 브로커 PVC capacity를 Prometheus에 직접 질의한 결과와
   Grafana proxy를 거쳐 질의한 결과에 같은 두 시계열이 나오는지 확인한다. `verify-collection.sh`로
   lag 2와 정상 대상 8개도 대조한다. `sova_last_successful_collection_timestamp_seconds`가
   가리키는 마지막 수집 성공 시각이 현재 시각에서 90초 이내이고 최근 2분간 `sova_collection_failures_total`의 증가량이 0이어야 한다.
8. 전용 kubeconfig를 선택한 터미널에서 port-forward를 실행하고 브라우저에서
   `http://localhost:3000/d/commerce-kafka-observation`을 연다. 정상 수집 대상 8개,
   의도한 실패 수집 대상의 `up=0`, delivery lag 2, 브로커별 공간·inode 값과 local-path
   control의 `No data`를 확인한다. `Ctrl-C`로 port-forward를 끝낸다.

전체 명령은 [commands.sh](commands.sh)에 본문 순서로 정리돼 있다. 이 파일은 참조용이라
통째로 실행하면 중단한다.

## 수집 구성과 권한 경계

Kafka 리소스의 `metricsConfig`는 JMX MBean을 Prometheus 이름으로 바꾸는 규칙을 참조한다.
이 실습은 JMX Prometheus Exporter를 선택한다. Strimzi Metrics Reporter는 같은 Kafka
리소스에서 선택할 수 있는 다른 방식이며 동시에 설정하지 않는다. 1.4.0에서 Reporter의 `allowList`를 변경하면 롤링 업데이트가 일어난다. Extra Metrics는
브로커 일반 지표를 대신하지 않고, 컨슈머 그룹이 커밋한 오프셋을 바탕으로 lag를
제공한다.

Prometheus의 `kafka-jmx` job은 `strimzi.io/cluster=commerce-kafka`, 노드 풀
`brokers|controllers`, 포트 이름 `tcp-prometheus`를 모두 확인한다. Extra Metrics도
같은 cluster 레이블과 포트 이름을 가질 수 있어 노드 풀 필터가 없으면 중복 수집될 수
있다. 기존 VM이나 관리형 Kafka에서 사용하던 JMX 규칙과 인스턴스 레이블을 이 Pod
발견 설정에 그대로 대입하지 않는다.

kubelet 볼륨 지표는 이 일회성 kind 환경에서 API server의 `nodes/proxy`를 통해
수집한다. 이 권한은 단순 조회 전용 권한이 아니다. Kubernetes 문서가 경고하듯 node
proxy 접근은 kubelet API를 거쳐 컨테이너 명령 실행 같은 강한 기능에 이를 수 있다.
운영 환경에서는 모니터링 전용 신원, 접근 경로와 감사 요구를 검토하고 권한을 더 좁힐
수 있는 배포 방식을 선택한다. kube-state-metrics는 별도 ServiceAccount를 사용해 이
권한을 상속하지 않으며 Pod·PVC·PV 목록만 읽는다.

static local PV의 1GiB는 Kubernetes에 선언한 용량이다. ext4 파일시스템의 실제 capacity는
메타데이터 영역 때문에 이 값보다 작다. 또한 파일시스템의 여유 공간을 모두 애플리케이션이 쓸 수 있다고 가정하지 않고,
실제 가용량은 available로 확인한다. `used + available`이 capacity와 같지 않을 수 있다. `kube_persistentvolumeclaim_*` 계열의
요청·상태 값과 `kubelet_volume_stats_*`의 실제 파일시스템 값은 목적이 다르다. `used`와
`available`은 Kafka log만이 아니라 checkpoint·metadata를 포함해 그 PVC mount에 있는
전체 파일시스템의 statfs 값이다.

## 실패 진단

| 관찰 | 의미 | 먼저 확인할 값 |
|---|---|---|
| 질의 결과가 빈 vector | 대상 또는 해당 시계열이 없음 | job 설정, metric 이름, PVC 통계 지원 |
| `up=0` | target은 있으나 scrape 실패 | 주소, 포트, 네트워크, 인증 |
| JMX gauge가 0 | 수집 성공 뒤 현재 값이 0 | `up=1`, 레이블과 집계 범위 |
| Kafka lag 시계열 없음 | 커밋한 컨슈머 그룹을 찾지 못함 | 전체 이름 필터, 커밋, 마지막 수집 성공 시각 |
| PVC 요청은 보이나 volume stats 없음 | 선언 상태와 사용량 계측은 별개 | kubelet endpoint, 드라이버·플러그인 지원 |
| Grafana `No data` | 0으로 단정할 수 없음 | 동일 PromQL의 Prometheus API 응답 |

`kubectl apply` 성공은 설정이 저장됐다는 뜻이다. Kafka 리소스의 `metadata.generation`과
`status.observedGeneration`이 같은지, `Ready=True`인지 확인한 뒤 원본 엔드포인트,
Prometheus `up`, 기대 시계열, Grafana proxy를 순서대로 확인한다.
대시보드에서 값이 없을 때 0으로 치환하면 수집 누락과 정상 0을 구분할 수 없으므로 이
예제는 null을 0으로 바꾸지 않는다.

## 정리

<!-- snippet:start ch07m-input-09 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch07m-input-09 -->

정리 스크립트는 전용 Kafka·monitoring 자원과 kind 클러스터를 삭제하고, 이 실습이
기록한 세 loop 장치와 mount만 정확히 확인해 해제한다. 전체 `losetup -D`, Docker
prune이나 다른 kind 클러스터 삭제는 실행하지 않는다. 정상 정리에서는 기록한 이미지의
loop 장치가 사라졌는지 확인한 뒤 전용 kubeconfig를 지운다. 외부에서 kind 노드를 먼저
삭제했다면 loop 상태는 더 확인할 수 없다고 표시하며 확인했다고 단정하지 않는다.
클러스터나 스토리지 정리에 실패하면 kubeconfig와 기록을 보존하므로 원인을 고친 뒤
같은 명령을 다시 실행할 수 있다.
