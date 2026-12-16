# 14장 실습: Kafka Connect 운영

이 실습은 PostgreSQL 주문 테이블의 초기 상태와 이후 변경을 Debezium으로 Kafka에
전달한다. TLS와 SCRAM으로 보호한 Kafka에서 Connect 워커의 내부 토픽·그룹·CDC
토픽 권한을 나눈다. 이어 커넥터를 일시 중지·중지·재시작하고 설정을 바꾸며,
DB 장애에서 복구한 결과를 원본 행, Kafka 레코드, 저장된 소스 오프셋으로 확인한다.
PostgreSQL에서는 계정·암호와 복제·테이블 권한을 확인한다. 이 로컬 실습에서는 DB 서버의
TLS 인증서를 신뢰할 수 있는지 검증하지 않는다.

## 사전 조건과 고정 사양

- Docker, kind, kubectl, openssl이 필요하다. macOS 검증 환경은 Colima이다.
  준비 스크립트의 DB 암호 생성에 필요한 `openssl version`을 먼저 확인한다. 없으면
  [부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
- Strimzi 1.4.0, Kafka 4.4.0, kind 노드 Kubernetes 1.36.4를 사용한다.
- Debezium PostgreSQL 3.7.1.Final과 PostgreSQL 17.6을 사용한다.
- 단일 kind 노드에 컨트롤러·브로커·Connect 워커·PostgreSQL을 각각 하나씩 실행한다.
  macOS ARM64의 Colima 구성 예시로 CPU 4개와 메모리 약 8GiB를 사용한다.
- `strimzi-ch14` 클러스터, `kafka` 네임스페이스, 전용 `.kubeconfig`,
  `strimzi-ch14-registry`와 호스트 포트 `127.0.0.1:15014`를 사용한다.
- 공식 Strimzi Connect Build를 실습한다. 빌드 Pod는 버전과 SHA-512를 고정한 공식
  Debezium 플러그인 아카이브를 받아 전용 로컬 레지스트리에 이미지를 저장한다.
  Strimzi 1.4.0은 Buildah로 이미지를 빌드한다. UBI9-micro 기반 워커에서
  `bash inspect.sh plugins`로 Java 25와 Debezium 플러그인 버전을 대조한다.

사전 빌드 이미지를 쓰는 환경에서는 같은 Strimzi 기본 이미지와 플러그인 디렉터리,
실행 사용자, 다운로드 URL과 체크섬을 보존해야 한다. 레지스트리의 TLS 신뢰와 push/pull
자격 증명도 빌드 시스템과 이미지를 가져갈 Kubernetes 노드에 각각 설정한다. 이 예제는
실행할 빌드 방식을 하나로 유지하기 위해 공식 Build만 사용한다.

## 시작 상태

`prepare.sh`는 새 클러스터에 Cluster Operator, TLS+SCRAM 리스너와 simple authorization을
사용하는 Kafka, 주문 3행이 있는 PostgreSQL, 전용 이미지 레지스트리를 준비한다.
PostgreSQL에는 임의 암호의 `debezium` 복제 계정과 `orders_publication`이 있다.
KafkaUser·내부 토픽·CDC 토픽·CLI·KafkaConnect·KafkaConnector는 만들지 않는다.
이 리소스들은 이 장의 직접 실습에서 적용한다.

운영 DB에 적용할 때는 서버 TLS와 접속 이름에 맞는 서버 인증서를 준비하고, CA
인증서를 Connect 워커에 읽기 전용으로 제공한다. Debezium 커넥터에는
`database.sslmode=verify-full`과 `database.sslrootcert`의 CA 파일 경로를 설정한다.
운영 환경에서는 잘못된 CA나 서버 이름을 쓰면 연결이 거부되는지 따로 확인한다.
올바른 설정으로 복구한 뒤에는 태스크가 실행되고 새 CDC 레코드가 도착하는지 확인한다. 이 예제의 실행·검증 결과에는 포함되지 않는다.

<!-- snippet:start ch14-input-01 -->
```bash
cd examples/ch14-connect-operations
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch14
```
<!-- snippet:end ch14-input-01 -->

준비가 중단되면 남은 Pod와 이벤트를 확인하고 `bash cleanup.sh`로 이 실습 환경만
정리한 뒤 다시 시작한다. 같은 이름의 클러스터·연결 파일·레지스트리는 재사용하지 않는다.

## 실행 순서

먼저 세 내부 토픽과 CDC 토픽을 만들고, Connect 워커와 관찰자의 KafkaUser를 적용한다.
Connect 워커가 사용하는 Kafka 사용자는 `orders-connect` 그룹,
`orders-connect-` 접두사의 내부 토픽, CDC 출력 토픽에만
접근한다. 별도 관찰자는 CDC 토픽을 읽기만 한다. PostgreSQL 출력에서 `debezium`이
로그인·복제 계정이지만 superuser가 아니며, DB·스키마·주문 테이블과 지정 publication에
필요한 권한만 가졌는지 확인한다.

<!-- snippet:start ch14-internal-topics -->
<!-- code-source: path=examples/ch14-connect-operations/manifests/connect-topics.yaml; region=ch14-internal-topics -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: orders-connect-configs
  labels:
    strimzi.io/cluster: commerce-kafka
spec:
  partitions: 1
  replicas: 1
  config:
    cleanup.policy: compact
    min.insync.replicas: 1
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: orders-connect-offsets
  labels:
    strimzi.io/cluster: commerce-kafka
spec:
  partitions: 1
  replicas: 1
  config:
    cleanup.policy: compact
    min.insync.replicas: 1
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: orders-connect-status
  labels:
    strimzi.io/cluster: commerce-kafka
spec:
  partitions: 1
  replicas: 1
  config:
    cleanup.policy: compact
    min.insync.replicas: 1
```
<!-- snippet:end ch14-internal-topics -->

<!-- snippet:start ch14-kafka-security -->
<!-- code-source: path=examples/ch14-connect-operations/manifests/kafka.yaml; region=ch14-kafka-security -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: Kafka
metadata:
  name: commerce-kafka
spec:
  kafka:
    version: 4.4.0
    metadataVersion: 4.4-IV2
    listeners:
      - name: scram
        port: 9093
        type: internal
        tls: true
        authentication:
          type: scram-sha-512
    authorization:
      type: simple
```
<!-- snippet:end ch14-kafka-security -->

<!-- snippet:start ch14-connect-user -->
<!-- code-source: path=examples/ch14-connect-operations/manifests/users.yaml; region=ch14-connect-user -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: connect-worker
  labels:
    strimzi.io/cluster: commerce-kafka
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
      - resource:
          type: group
          name: orders-connect
          patternType: literal
        operations:
          - Read
      - resource:
          type: topic
          name: orders-connect-
          patternType: prefix
        operations:
          - Read
          - Write
      - resource:
          type: topic
          name: commerce.public.orders
          patternType: literal
        operations:
          - Write
```
<!-- snippet:end ch14-connect-user -->

<!-- snippet:start ch14-input-02 -->
```bash
kubectl -n kafka apply -f manifests/connect-topics.yaml
kubectl -n kafka apply -f manifests/users.yaml
kubectl -n kafka wait kafkatopic --all --for=condition=Ready --timeout=180s
kubectl -n kafka wait kafkauser --all --for=condition=Ready --timeout=180s
kubectl -n kafka apply -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client --for=condition=Ready --timeout=180s
bash inspect.sh db-security
```
<!-- snippet:end ch14-input-02 -->

`KafkaConnect` 선언을 적용하고 Cluster Operator가 빌드 Pod와 워커 Pod를 배포할 때까지
기다린 뒤 플러그인 목록을 확인한다. `Ready`는 워커가 준비됐다는 뜻이며, 플러그인 목록에
PostgreSQL 커넥터 클래스가 있어야 워커가 플러그인을 인식했다고 판정할 수 있다.
선언의 URL로 Debezium 버전을 고정하고 SHA-512로 내려받은 플러그인 아카이브의
무결성을 확인한다. YAML의 줄 끝 `\`는 긴 문자열을 공백 없이 이어 쓴다.

Kafka 4.4.0에서 이전 판의 Debezium 3.3.1.Final을 쓰면 플러그인 목록에 클래스가
보여도 [태스크가 `Sanitizer`를 찾지 못해 실패한다](https://github.com/debezium/dbz/issues/2555).
빌드한 이미지에 3.7.1.Final이 들어 있는지 확인하고 커넥터와 태스크 상태를 각각 확인한다.

`config.providers: env`와 `EnvVarConfigProvider`는 커넥터의
`${env:DB_PASSWORD}` 참조를 해석한다. 워커 환경 변수는 `orders-db-auth` Secret의
`replication-password` 키에서 가져온다. Secret을 바꾸면 실행 중인 워커 환경 변수는
갱신되지 않으므로 워커가 새 값을 읽도록 롤링하고 DB 재접속과 새 CDC 레코드를 확인한다.

<!-- snippet:start ch14-connect-deployment -->
<!-- code-source: path=examples/ch14-connect-operations/manifests/connect.yaml; region=ch14-connect-deployment -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaConnect
metadata:
  name: orders-connect
  annotations:
    strimzi.io/use-connector-resources: "true"
spec:
  version: 4.4.0
  replicas: 1
  bootstrapServers: commerce-kafka-kafka-bootstrap:9093
  groupId: orders-connect
  configStorageTopic: orders-connect-configs
  offsetStorageTopic: orders-connect-offsets
  statusStorageTopic: orders-connect-status
  tls:
    trustedCertificates:
      - secretName: commerce-kafka-cluster-ca-cert
        certificate: ca.crt
  authentication:
    type: scram-sha-512
    username: connect-worker
    passwordSecret:
      secretName: connect-worker
      password: password
  config:
    config.storage.replication.factor: 1
    offset.storage.replication.factor: 1
    status.storage.replication.factor: 1
    offset.flush.interval.ms: 1000
    topic.creation.enable: false
    key.converter: org.apache.kafka.connect.json.JsonConverter
    value.converter: org.apache.kafka.connect.json.JsonConverter
    key.converter.schemas.enable: false
    value.converter.schemas.enable: false
    config.providers: env
    config.providers.env.class: >-
      org.apache.kafka.common.config.provider.EnvVarConfigProvider
  build:
    output:
      type: docker
      image: strimzi-ch14-registry:5000/orders-connect:dbz-3.7.1
      additionalPushOptions: ["--tls-verify=false"]
    plugins:
      - name: debezium-postgres
        artifacts:
          - type: tgz
            url: "https://repo.maven.apache.org/maven2/io/debezium/\
              debezium-connector-postgres/3.7.1.Final/\
              debezium-connector-postgres-3.7.1.Final-plugin.tar.gz"
            sha512sum: "d118c8eb994153c9cb687ee9071d09d07b5a03aafc03f5d89\
              8bd8ffa86ba801342be30723736f8d2803ae4a708a33295335f54d9f1af99d8c\
              348461579a85868"
  template:
    connectContainer:
      env:
        - name: DB_PASSWORD
          valueFrom:
            secretKeyRef:
              name: orders-db-auth
              key: replication-password
```
<!-- snippet:end ch14-connect-deployment -->

<!-- snippet:start ch14-input-03 -->
```bash
kubectl -n kafka apply -f manifests/connect.yaml
kubectl -n kafka wait kafkaconnect/orders-connect \
  --for=condition=Ready --timeout=1200s
bash inspect.sh plugins
```
<!-- snippet:end ch14-input-03 -->

커넥터를 만든 뒤 초기 스냅샷 3건, INSERT, UPDATE를 순서대로 대조한다. `op=r`은
기존 행 읽기, `op=c`는 생성, `op=u`는 변경이다. 아래 오프셋은 새 환경에서 이 순서를
한 번 실행했을 때의 Kafka 위치이며 주문 식별자나 PostgreSQL LSN과 같은 값이 아니다.
`wait-connector-state.sh`는 Cluster Operator가 현재 generation을 관찰했고 커넥터와
태스크가 요청한 상태에 함께 도달했을 때만 종료한다.

<!-- snippet:start ch14-connector -->
<!-- code-source: path=examples/ch14-connect-operations/manifests/connector.yaml; region=ch14-connector -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaConnector
metadata:
  name: orders-source
  labels:
    strimzi.io/cluster: orders-connect
spec:
  class: io.debezium.connector.postgresql.PostgresConnector
  tasksMax: 1
  listOffsets:
    toConfigMap:
      name: orders-source-offsets
  config:
    database.hostname: orders-db
    database.port: 5432
    database.user: debezium
    database.password: ${env:DB_PASSWORD}
    database.dbname: commerce
    topic.prefix: commerce
    plugin.name: pgoutput
    slot.name: orders_slot
    publication.name: orders_publication
    publication.autocreate.mode: disabled
    table.include.list: public.orders
    snapshot.mode: initial
    include.schema.changes: false
    errors.max.retries: 0
```
<!-- snippet:end ch14-connector -->

<!-- snippet:start ch14-input-04 -->
```bash
kubectl -n kafka apply -f manifests/connector.yaml
bash wait-connector-state.sh RUNNING
bash inspect.sh records 0 3
bash data/apply-sql.sh data/insert.sql
bash inspect.sh records 3 1
bash data/apply-sql.sh data/update.sql
bash inspect.sh records 4 1
```
<!-- snippet:end ch14-input-04 -->

### 일시 중지와 재개

`paused`는 커넥터와 태스크 인스턴스를 유지하며 처리를 멈춘다. `stopped`는 커넥터
설정과 저장된 소스 오프셋을 남기고 태스크를 종료한다. 두 상태에서 PostgreSQL에 쌓인
변경은 저장된 소스 오프셋과 복제 슬롯이 유효할 때 `running`으로 돌아온 뒤 전달된다.
`spec.listOffsets`와
`strimzi.io/connector-offsets=list`는 Connect가 저장한 PostgreSQL 소스 위치를
`orders-source-offsets` ConfigMap의 `offsets.json`에 기록한다. 변경 전후마다 새 목록을
요청해 값이 바뀌지 않았는지 확인한다. 이 값과 Kafka 레코드 오프셋, DB 슬롯의 LSN을 같은
숫자로 해석하지 않는다.

두 상태만으로는 얼마나 오래 중단해도 안전한지 알 수 없다. Connect 운영자는 중단 예상 시간과 쓰기량을
DB 운영자와 공유하고, DB 운영자는 현재 WAL 위치와 슬롯의 `restart_lsn` 차이, 남은
디스크와 슬롯 보존 정책을 관찰한다. 공간 확보를 위해 슬롯을 먼저 삭제하면 저장된 Connect
오프셋이 있어도 같은 위치에서 재개하지 못할 수 있다.

커넥터를 일시 중지한 뒤 주문 1005를 저장한다. Kafka 끝 위치와 `offsets.json`의 소스
위치가 진행하지 않는지 확인하고, 다시 실행한 뒤 오프셋 5에서 주문 1005가 전달되는지
대조한다.

<!-- snippet:start ch14-input-05 -->
```bash
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"paused"}}'
bash wait-connector-state.sh PAUSED
bash inspect.sh slot
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
bash data/apply-sql.sh data/during-pause.sql
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"running"}}'
bash wait-connector-state.sh RUNNING
bash inspect.sh records 5 1
```
<!-- snippet:end ch14-input-05 -->

### 중지와 설정 변경

커넥터를 중지하면 태스크가 없어지고, 이 실행에서는 PostgreSQL 복제 슬롯 연결도
끊겼다. 주문 1006을 저장한 뒤 Kafka 끝 위치와 `offsets.json` 내용이 그대로인지
확인한다. 슬롯의 `active` 값은 이 Debezium 구성과 관찰 시점의 결과이므로 다른
커넥터의 공통 동작으로 확대하지 않는다.

<!-- snippet:start ch14-input-06 -->
```bash
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"stopped"}}'
bash wait-connector-state.sh STOPPED
bash inspect.sh slot
bash data/apply-sql.sh data/during-stop.sql
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
```
<!-- snippet:end ch14-input-06 -->

설정 변경에서는 `column.exclude.list=public.orders.amount`를 추가한다. 조정이 끝난 뒤
REST 설정과 새 CDC 레코드에서 `amount`가 빠졌는지 함께 확인한다. 원본 DB의 주문 1006,
1007에는 금액이 남아 있어야 한다. 태스크 0 재시작 요청 뒤에는 주석 제거와
Cluster Operator 로그, 후속 주문 1007 전달을 확인한다.

<!-- snippet:start ch14-input-07 -->
```bash
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"config":{"column.exclude.list":"public.orders.amount"}}}'
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"running"}}'
bash wait-connector-state.sh RUNNING
bash inspect.sh connector-config
bash inspect.sh records 6 1
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/restart-task="0" --overwrite
bash wait-annotation.sh strimzi.io/restart-task
bash wait-connector-state.sh RUNNING
bash data/apply-sql.sh data/after-restart.sql
bash inspect.sh records 7 1
```
<!-- snippet:end ch14-input-07 -->

### 플러그인 누락과 DB 장애 복구

없는 플러그인 클래스를 지정한 별도 커넥터를 만들고 그 리소스만 `NotReady`인지
확인한다. 플러그인 목록에 정상 Debezium 클래스가 남아 있고 `orders-source`가 계속
실행되면 워커 전체 장애와 구분할 수 있다.

<!-- snippet:start ch14-input-08 -->
```bash
kubectl -n kafka apply -f manifests/connector-missing.yaml
kubectl -n kafka wait kafkaconnector/missing-plugin \
  --for=condition=NotReady --timeout=180s
kubectl -n kafka get kafkaconnector missing-plugin \
  -o jsonpath='{.status.conditions}{"\n"}'
bash inspect.sh plugins
bash inspect.sh status
kubectl -n kafka delete -f manifests/connector-missing.yaml
```
<!-- snippet:end ch14-input-08 -->

DB를 중단하면 워커와 커넥터 인스턴스가 남아 있어도 태스크가 실패할 수 있다. 먼저
`inspect.sh status`에서 `KafkaConnect`는 `Ready`, 커넥터는 `RUNNING`, 태스크는 `FAILED`인지
확인한다. PostgreSQL 연결이 끊긴 원인도 확인한다.

<!-- snippet:start ch14-outage-observe -->
```bash
kubectl -n kafka scale deployment/orders-db --replicas=0 && \
  kubectl -n kafka wait kafkaconnector/orders-source \
    --for=condition=NotReady --timeout=300s && \
  bash inspect.sh status
```
<!-- snippet:end ch14-outage-observe -->

DB를 복구한 뒤 실패한 태스크의 소스 오프셋 목록을 새로 요청한다. Operator가 목록 요청
주석을 제거한 뒤 ConfigMap의
내용과 `orders_slot`을 검사한다. `check-restart.sh`는 저장된
`lsn_commit`·`lsn`과 슬롯의 `restart_lsn`·`confirmed_flush_lsn`, `wal_status`를 대조한다.
슬롯이 없거나 사용 중이거나 WAL이 `reserved`/`extended` 상태가 아니거나 위치 관계가 맞지 않으면
`STOP`과 함께 실패한다. 슬롯의 존재나 `retained_wal_bytes`만으로 재개를 보장할 수 없다.

첫 검사를 통과하면 주문 1008을 넣고 같은 검사를 다시 수행한다. `&&`로 연결한 명령은
실패한 단계에서 멈춘다. 두 번째 검사를 통과해 재시작 주석을 제출한 경우에만 주석 제거와
태스크의 `RUNNING` 전환을 기다린다. 주문 1008이 Kafka 오프셋 8에 도착하고 슬롯과
`offsets.json`의 소스 오프셋이 다시 진행해야 복구가 끝난다.

<!-- snippet:start ch14-input-09 -->
```bash
kubectl -n kafka scale deployment/orders-db --replicas=1 && \
  kubectl -n kafka rollout status deployment/orders-db --timeout=180s && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/connector-offsets=list --overwrite && \
  bash wait-annotation.sh strimzi.io/connector-offsets && \
  bash inspect.sh source-offsets && \
  bash inspect.sh slot && \
  bash check-restart.sh && \
  bash data/apply-sql.sh data/after-outage.sql && \
  bash check-restart.sh && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/restart-task="0" --overwrite && \
  bash wait-annotation.sh strimzi.io/restart-task && \
  bash wait-connector-state.sh RUNNING && \
  bash inspect.sh records 8 1 && \
  bash inspect.sh slot && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/connector-offsets=list --overwrite && \
  bash wait-annotation.sh strimzi.io/connector-offsets && \
  bash inspect.sh source-offsets && \
  bash verify-records.sh
```
<!-- snippet:end ch14-input-09 -->

검사가 `STOP`으로 끝나면 DB와 CDC 기록을 보존한 채 불일치를 조사한다. 두 번째 검사에서
멈췄다면 주문 1008은 이미 커밋된 상태다. 원인을 해결하고 태스크 0이 여전히 `FAILED`이면
복구 블록을 처음부터 다시 실행한다. 기존 주문의 상태가 `CREATED`이고 금액이 `96000`이면
그 행을 사용하고, 값이 다르면 오류로 중단한다. 재시작 주석을 제출한 뒤 관찰 단계에서
실패했다면 주석과 커넥터 상태를 조회한 뒤 남은 관찰을 이어 간다.

마지막 `verify-records.sh`는 끝 위치 9와 오프셋 0~8의 주문 ID·연산·`amount` 포함 여부를
모두 대조한다. 이어 source offset의 `lsn_commit`과 슬롯의 `confirmed_flush_lsn`이
마지막 입력까지 처리한 뒤 일치하는지 확인한다. 이 두 값이 모든 시점에 항상 같다는 뜻은 아니다.

전체 실습을 반복하려면 환경을 정리하고 새로 시작한다.

## 정리

다음 명령은 이 장의 Kafka 토픽과 Connect 내부 상태, PostgreSQL 데이터와 복제 슬롯,
전용 로컬 레지스트리의 빌드 이미지를 삭제한다. 다른 kind 클러스터와 Docker 이미지는 변경하지 않는다.

<!-- snippet:start ch14-input-10 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch14-input-10 -->

정리는 이미 완료된 상태에서도 다시 실행할 수 있다. 실패하면 전용 kubeconfig를 남겨
같은 명령으로 재시도할 수 있게 한다.
