# 8장 지표로 상태를 판단하고 알림 구성하기

실제 메시지·커밋과 소비 지연, 복제 상태, PVC 공간과 수집 상태를 대조한다.
새 전용 환경에서 pending→firing→해제를 관찰하며 외부 통지 전송은 다루지 않는다.

## 준비와 실행 조건

- kind 0.33.0·Kubernetes 1.36.4·Strimzi 1.4.0·Kafka 4.4.0·메타데이터 `4.4-IV2`·Prometheus 3.13.1을 사용한다.
- Bash, Docker, kind, kubectl, jq, awk, cmp, shasum이 필요하다.
- macOS ARM64에서 Colima에 CPU 4개와 메모리 8GiB를 할당해 검증했다.
  이전 판의 [WSL2 실습](../appendix-a/README.md#wsl2-실행-검증)에서는 다른 장과 동시에
  실행하자 Grafana가 300초 안에 준비되지 않았다. 이 장만 다시 실행했을 때는 알림이
  발동하고 해제되는 것까지 확인했다.
- 클러스터는 `strimzi-ch08-signals-alerts`, 컨텍스트는 `kind-strimzi-ch08-signals-alerts`,
  연결 파일은 이 디렉터리의 `.kubeconfig`다. 기존 같은 이름·연결 파일을 덮어쓰지 않는다.
- 준비는 컨트롤러 1개·브로커 2개, RF2·파티션 1개의 빈 `orders`·`healthcheck`,
  클라이언트, 7장과 같은 수집 구성과 **빈 알림 규칙**을 새 전용 클러스터에 만든다.
  메시지와 그룹은 독자가 만든다.
- 각 Kafka PVC에는 전용 1GiB ext4 파일시스템을 연결한다. Kubernetes의 선언 용량과
  실제 capacity는 다르고 used·available은 Kafka 로그만이 아닌 파일시스템 전체 값이다.
- 이 일회성 kind의 kubelet 수집은 `nodes/proxy` 권한을 사용한다. 단순 조회 전용 권한이
  아니므로 운영 환경의 신원·접근·감사 구성을 대신하지 않는다. 내부 평문 listener를 쓴다.

준비 전에 `jq --version`과 `command -v shasum`을 확인한다. 두 도구의 OS별 설치는
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.

저장소 루트에서 시작해 같은 터미널에서 실행한다. 실패한 단계에서 멈추고 원인을 확인한다.
`commands.sh`는 참조용이며 통째로 실행하면 중단한다. 새 터미널에서는 이 디렉터리로
이동해 전용 kubeconfig·컨텍스트를 다시 선택한다.

## 1. 새 관측 환경 준비

7장과 같은 수집 구성을 새 전용 클러스터에 준비하되 규칙은 비어 있다. 정상 수집 대상
8개, 두 브로커 PVC 통계와 URP 0을 확인한다. 이때 알림이 없다는 사실은 규칙 설정 완료를
뜻하지 않는다.

<!-- snippet:start ch08s-input-01 -->
```bash
cd examples/ch08-signals-alerts
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch08-signals-alerts
```
<!-- snippet:end ch08s-input-01 -->

## 2. 기준 입력과 소비

`traffic.sh seed`는 토픽이 비어 있고 그룹이 없을 때만 실행한다. 입력 3건의 내용과 순서를 수신 결과와 대조한다.
커밋 위치/끝 오프셋/lag는 3/3/0이어야 한다. `replicas`의 ISR에는 두 브로커가 있어야 한다.

<!-- snippet:start ch08s-input-02 -->
```bash
bash traffic.sh seed
bash traffic.sh replicas
```
<!-- snippet:end ch08s-input-02 -->

## 3. 알림 규칙 검사와 적용

파일을 검사한 뒤 ConfigMap을 적용한다. `reload-rules.sh`는 Pod에 투영된 파일이 원본과 같은지 확인한다.
HUP 뒤에는 규칙을 다시 불러온 시각과 성공 값, 9개 규칙의 health를 확인하고 Pod와 프로세스가 그대로인지 점검한다. 이후
기준선은 규칙이 로드된 채 inactive이고 원인 지표도 정상이어야 한다. `for: 30s`에
수집·평가 주기의 시간이 더해지므로 입력 30초 뒤 firing을 보장하지 않는다.

`promtool test rules`가 `monitoring/collection.test.yml`의 합성 표본으로 두 규칙을 검사한다.
`up=1`이어도 Extra Metrics가 Kafka에서 새 값을 읽지 못하면 이전 lag가 남는다.
`sova_last_successful_collection_timestamp_seconds`가 가리키는 마지막 성공 시각부터 90초가 넘었는지,
`sova_collection_failures_total`이 최근 2분간 늘었는지 따로 본다. 이 조건이 각각
30초 지속되면 `ExtraMetricsStale`과 `ExtraMetricsCollectionFailing`이 발생한다.
성공 시각이 갱신되고 최근 실패 증가량이 0으로 돌아오는 경우도 검사한다.

실제 클러스터에서는 `verify-lag-state.sh`가 CLI로 위치를 읽고 `verify-collection.sh`로
Prometheus와 Grafana 데이터 소스의 lag와 정상 대상 8개를 같은 시각에 대조한다.
Extra Metrics가 30초마다 오프셋을 읽으므로 Prometheus의 수집·평가 주기와 별도로
기다린다. HTTP 수집을 복구한 뒤에도 두 지표와 lag를 확인한다.

<!-- snippet:start ch08s-input-03 -->
```bash
kubectl -n monitoring exec -i deployment/prometheus -- \
  sh -c 'cat > /tmp/ch08-rules.yml' < monitoring/rules.yml
kubectl -n monitoring exec deployment/prometheus -- \
  promtool check rules /tmp/ch08-rules.yml
kubectl -n monitoring exec -i deployment/prometheus -- \
  sh -c 'cat > /tmp/ch08-test.yml' < monitoring/collection.test.yml
kubectl -n monitoring exec deployment/prometheus -- \
  promtool test rules /tmp/ch08-test.yml
kubectl -n monitoring create configmap prometheus-rules \
  --from-file=rules.yml=monitoring/rules.yml --dry-run=client -o yaml | \
  kubectl -n monitoring apply -f -
bash reload-rules.sh
bash verify-baseline.sh
bash verify-lag-state.sh 3 3 0 inactive
```
<!-- snippet:end ch08s-input-03 -->

## 4. 소비 적체 발생

컨슈머를 실행하지 않은 채 eventId가 서로 다른 레코드 1,200건을 추가한다. 커밋 3은 그대로이고
끝 위치 1,203·CLI와 Extra Metrics lag 1,200, pending→firing을 확인한다. ISR·URP를
함께 읽으며 소비 적체만으로 브로커 복제 장애를 결론 내리지 않는다.

<!-- snippet:start ch08s-input-04 -->
```bash
bash traffic.sh burst
bash wait-alert.sh DeliveryLag pending
bash verify-lag-state.sh 3 1203 1200 firing
bash traffic.sh replicas
```
<!-- snippet:end ch08s-input-04 -->

## 5. 소비 재개와 해제

입력 1,200건과 수신 내용을 정확히 비교하고 커밋 위치와 끝 오프셋이 모두 1,203이며
lag가 0인지 확인한다.
그 뒤에도 규칙이 로드돼 `health=ok`이고 일치하는 알림 인스턴스가 없어야 해제로 판단한다.
커밋은 소비 재개 위치이며 외부 업무 처리 완료를 증명하지 않는다.

<!-- snippet:start ch08s-input-05 -->
```bash
bash traffic.sh consume
bash verify-lag-state.sh 1203 1203 0 inactive
```
<!-- snippet:end ch08s-input-05 -->

## 6. 제한된 실제 공간 변화

브로커 0 PVC의 `/volume/.ch08-space-probe.bin`에 실제 블록을 할당한 64MiB 파일만 만든다.
같은 경로에 파일이나 심볼릭 링크가 있거나 가용 공간이 부족하면 중단한다. 출력된 PVC·PV 연결, 실제 df와
Prometheus capacity·used·available, ratio < 0.95를 확인하고 공간 알림이 pending에서
firing으로 바뀌는지 관찰한다. 0.95는 이 작은 변화의 실습 전용 임계값이며 운영 권고가
아니다. 브로커 1에는 같은 알림이 없어야 한다.

<!-- snippet:start ch08s-input-06 -->
```bash
bash space-pressure.sh fill
bash wait-alert.sh BrokerPVCFreeSpaceLow pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-space-state.sh firing
bash traffic.sh replicas
```
<!-- snippet:end ch08s-input-06 -->

## 7. 정확한 파일 회수와 공간 회복

보조 스크립트가 PVC·파일 종류·정확한 크기를 확인한 뒤 그 파일만 지운다. 수집 시차를 기다려
used·available의 회복, ratio ≥ 0.95와 알림 해제를 확인한다. Kafka 파일은 지우지 않는다.

<!-- snippet:start ch08s-input-07 -->
```bash
bash space-pressure.sh release
bash verify-space-state.sh resolved
```
<!-- snippet:end ch08s-input-07 -->

## 8. Extra Metrics 수집만 실패시키기

Prometheus의 Extra Metrics 수집 대상 포트만 9404에서 9405로 바꾼다. 원본 9404 엔드포인트와
Kafka listener는 유지한다. `up=0`이고 수집 실패 알림이 firing인 동안에도 healthcheck 고유
메시지를 보내고 끝 오프셋 증가와 정확한 읽기를 확인한다. 다른 수집 대상 7개는 `up=1`,
URP는 0이고 ISR에는 브로커 2개가 있는지도 대조한다.

<!-- snippet:start ch08s-input-08 -->
```bash
bash set-scrape.sh fail
bash wait-alert.sh ExtraMetricsScrapeFailed pending
bash verify-scrape-state.sh failed
bash traffic.sh roundtrip scrape-failed
bash traffic.sh replicas
```
<!-- snippet:end ch08s-input-08 -->

## 9. 수집 복구

job과 포트를 원래대로 되돌리고 설정을 다시 불러온 시각이 갱신됐는지 확인한다. `up=1`이고
lag 표본의 실제 값이 0이며 수집 실패 알림이 해제됐는지 확인한다.

<!-- snippet:start ch08s-input-09 -->
```bash
bash set-scrape.sh restore
bash verify-scrape-state.sh healthy
```
<!-- snippet:end ch08s-input-09 -->

## 10. 수집 대상 누락 구분

이번에는 Extra Metrics job을 뺀다. 활성 수집 대상 0개와
`absent_over_time(up{job="extra-metrics"}[1m])=1`을 함께 확인한 뒤 별도 부재 알림이
pending에서 firing으로 바뀌는지 관찰한다. instant `up`은 lookback 안의 이전 값 1을
잠시 반환할 수 있으며, 단순 `up == 0` 알림은 이 경우를 검출하지 못한다.

<!-- snippet:start ch08s-input-10 -->
```bash
bash set-scrape.sh omit
bash wait-alert.sh ExtraMetricsTargetMissing pending
bash verify-scrape-state.sh missing
```
<!-- snippet:end ch08s-input-10 -->

## 11. 누락 복구와 최종 기준선

job을 복구하고 실제 표본·알림·규칙 health를 다시 확인한다. 누락된 시계열을
0으로 바꾸거나 규칙이 삭제돼 알림이 없는 것을 정상으로 처리하지 않는다.

<!-- snippet:start ch08s-input-11 -->
```bash
bash set-scrape.sh restore
bash verify-scrape-state.sh healthy
bash verify-baseline.sh
```
<!-- snippet:end ch08s-input-11 -->

## 12. PVC used 통계만 누락시키고 복구

`set-scrape.sh drop-used`는 Prometheus kubelet job에서 namespace `kafka`의 브로커 0
PVC `used_bytes`만 수집한 뒤 저장하기 직전에 제외한다. kubelet 원본 통계와 PVC·Pod는 변경하지 않는다.
보조 스크립트는 생성한 설정 전체와 Pod의 projected file을 비교하고 `promtool` 검사 뒤
SIGHUP으로 다시 불러온다. reload 시각이 갱신되고 Pod와 프로세스는 그대로인지도 확인한다.

`verify-pvc-stats-missing.sh`는 kubelet·KSM의 `up=1`, 두 PVC의 API/KSM Bound와
브로커 Pod claim, raw kubelet의 세 표본, Prometheus 표본과 부재 원인 식을 출력한다.
설정 적용 직후에는 시간이 짧은 pending을 먼저 읽고, 이어 PVC 0의 firing과 PVC 1의
알림 부재를 확인한다. 복구 뒤 세 표본과 inactive를 대조한다.

<!-- snippet:start ch08s-input-11a -->
```bash
bash verify-pvc-stats-missing.sh healthy
bash set-scrape.sh drop-used
bash wait-alert.sh BrokerPVCStatsMissing pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh drop-used
bash set-scrape.sh restore
bash wait-alert.sh BrokerPVCStatsMissing inactive \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh healthy
```
<!-- snippet:end ch08s-input-11a -->

## 13. PVC 세 통계를 모두 누락시키고 복구

이번에는 브로커 0 PVC의 capacity·used·available을 모두 버린다. PVC 0 원인 식의 값
1과 pending→firing, PVC 1의 세 통계 유지와 알림 부재를 확인한다. 복구 뒤에는 원래
Prometheus 설정, 9개 규칙과 8개 수집 대상의 정상 상태까지 다시 확인한다.

<!-- snippet:start ch08s-input-11b -->
```bash
bash set-scrape.sh drop-all
bash wait-alert.sh BrokerPVCStatsMissing pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh drop-all
bash set-scrape.sh restore
bash wait-alert.sh BrokerPVCStatsMissing inactive \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh healthy
bash verify-baseline.sh
```
<!-- snippet:end ch08s-input-11b -->

실제 PVC의 used 값은 이 검증에서 0이 아니었다. `vector(0)`은 값이 0인 표본을 반환하고
`absent(vector(0))`은 빈 결과를 반환한다. 이 두 식의 의미는 실제 PVC 표본과 알림을 검증하는 과정과 별도로 확인한다.

## 14. 실습 정리

Kafka·monitoring·전용 PVC 데이터와 이 클러스터가 삭제된다. 기록한 세 loop 장치와
mount만 대조해 해제하고 클러스터 부재를 확인한 뒤 kubeconfig를 제거한다. 실패하면
기록과 연결 파일을 남겨 조사한다. 호스트 `results/`의 입력·대조 파일과 이미지 캐시는 남는다.

<!-- snippet:start ch08s-input-12 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch08s-input-12 -->

## 반복·부분 실패와 진단

조회는 반복할 수 있지만 seed·burst는 정해진 시작 위치를 검사한다. burst 입력이 남으면
재주입을 거부하므로 전송 실패 뒤 무조건 재실행하지 않는다. 기존 결과를 보존하고 토픽의
끝 위치·그룹 커밋·실제 메시지를 먼저 조사한다. 같은 ID의 송수신 검증 재실행도 메시지를
추가하며 다른 프로듀서는 이 실습 토픽에 쓰지 않는다. 전체 재실행은 cleanup 뒤 `results/`를
별도로 보관하고 새 환경에서 시작한다.

`query-value.sh`는 정확히 하나의 유한 수치 표본을 요구한다. 빈 vector·오류·NaN은 실패다.
`wait-alert.sh`는 알림의 상태·레이블·값을 읽으며 inactive에도 규칙의 로드·health를 확인한다.
각 상태 검증 스크립트는 lag·up·공간 값 등 원인 지표를 함께 검사한다. 조회 제한이 지나면
최근 값과 이벤트·Pod 상태를 읽고, 제한 시간만 늘려 성공으로 처리하지 않는다.

PVC 통계 누락 실습 도중 멈췄다면 먼저 `bash set-scrape.sh restore`로 기준 설정을
되돌리고 PVC 0의 알림 해제와 `bash verify-pvc-stats-missing.sh healthy`를 확인한다.
다시 pending을 관찰하려면 해제를 확인한 뒤 하나의 drop 모드만 새로 적용한다. raw
kubelet 세 표본이나 KSM `up`·Bound가 빠졌다면 이 실습의 선택적 수집 누락으로 판정하지
말고 원본 수집 경로와 PVC 상태부터 조사한다.

`BrokerPVCStatsMissing` 규칙은 이 실습에서 기대하는 두 PVC의 capacity·used·available
각각의 부재를 평가한다. TLS·인증·ACL, 실제 브로커 장애,
최대 처리량·장기 공간 예측과 Alertmanager 외부 통지는 이 장의 검증 범위가 아니다.

## 제공 알림 규칙

아래 규칙의 지속 시간은 모두 30초다. 공간 임계값은 실습 전용이며 부재 규칙은
예상 표본이 없다는 신호다. 원인 지표와 규칙 health도 함께 확인한다.

<!-- snippet:start ch08s-source-rules -->
<!-- code-source: path=examples/ch08-signals-alerts/monitoring/rules.yml; region=ch08s-source-rules -->
```yaml
groups:
  - name: commerce-kafka
    rules:
      - alert: DeliveryLag
        expr: >-
          sum(kafka_consumergroup_lag{
            consumergroup="delivery",topic="orders"
          }) > 0
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: Delivery has unconsumed records.
      - alert: UnderReplicated
        expr: >-
          sum(kafka_server_replicamanager_underreplicatedpartitions) > 0
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: Some replicas are outside ISR.
      - alert: ExtraMetricsScrapeFailed
        expr: up{job="extra-metrics"} == 0
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: Prometheus cannot scrape Extra Metrics.
      - alert: ExtraMetricsTargetMissing
        expr: absent_over_time(up{job="extra-metrics"}[1m])
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: The expected Extra Metrics target is absent.
      - alert: ExtraMetricsStale
        expr: >-
          time() - sova_last_successful_collection_timestamp_seconds{
            job="extra-metrics"
          } > 90
          and on(job, instance) (up{job="extra-metrics"} == 1)
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: Extra Metrics has no recent successful collection.
      - alert: ExtraMetricsCollectionFailing
        expr: >-
          increase(sova_collection_failures_total{
            job="extra-metrics"
          }[2m]) > 0
          and on(job, instance) (up{job="extra-metrics"} == 1)
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: Extra Metrics recorded a failed collection.
      - alert: BrokerPVCFreeSpaceLow
        expr: >-
          kubelet_volume_stats_available_bytes{
            namespace="kafka",
            persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"
          }
          /
          kubelet_volume_stats_capacity_bytes{
            namespace="kafka",
            persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"
          }
          < 0.95
        for: 30s
        labels:
          severity: warning
        annotations:
          summary: A broker PVC has less than 95% space available in this lab.
      - alert: BrokerPVCStatsMissing
        expr: >-
          absent(kubelet_volume_stats_capacity_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-0"
          })
          or
          absent(kubelet_volume_stats_used_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-0"
          })
          or
          absent(kubelet_volume_stats_available_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-0"
          })
        for: 30s
        labels:
          severity: warning
          persistentvolumeclaim: data-0-commerce-kafka-brokers-0
        annotations:
          summary: Expected broker PVC space series are missing.
      - alert: BrokerPVCStatsMissing
        expr: >-
          absent(kubelet_volume_stats_capacity_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-1"
          })
          or
          absent(kubelet_volume_stats_used_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-1"
          })
          or
          absent(kubelet_volume_stats_available_bytes{
            namespace="kafka",
            persistentvolumeclaim="data-0-commerce-kafka-brokers-1"
          })
        for: 30s
        labels:
          severity: warning
          persistentvolumeclaim: data-0-commerce-kafka-brokers-1
        annotations:
          summary: Expected broker PVC space series are missing.
```
<!-- snippet:end ch08s-source-rules -->
