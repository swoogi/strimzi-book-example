# 15장 실습: HTTP Bridge 운영

HTTP 클라이언트가 Bridge 프로세스에 주문 이벤트 전송을 요청한다. 이어 Bridge 소비
인스턴스(consumer instance)를 만들어 토픽을 구독하고 레코드를 조회한 뒤 소비 위치를
명시적으로 커밋한다. 인스턴스를 삭제한 뒤
같은 Kafka 컨슈머 그룹 ID로 다시 만들어 Kafka에 커밋된 위치부터 재개한다. HTTP 요청
검증 오류와 Kafka 권한 오류는 HTTP 상태와 레코드별 결과에서 구분한다.

## 사전 조건과 고정 사양

- Docker, kind, kubectl, Bash, curl과 예제 저장소 전체가 필요하다.
  호스트의 `curl --version`을 먼저 확인한다. 없으면
  [부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
- Strimzi 1.4.0, Kafka 4.4.0, Bridge 1.3.0, kind 0.33.0,
  Kubernetes 1.36.4를 사용한다.
- 단일 kind 노드를 사용한다. macOS ARM64의 Colima 구성 예시는 CPU 4개와 메모리 약 8GiB다.
  실제 자원 사용량은 환경에 따라 달라진다.
- 전용 클러스터 `strimzi-ch15`, 네임스페이스 `kafka`, `.kubeconfig`를 사용한다.
- Bridge 프로세스 안의 Kafka 클라이언트가 브로커에 연결할 때 TLS와 SCRAM-SHA-512를
  사용한다. `bridge-client`에는 `orders` 읽기·쓰기와 `delivery-http-group` 읽기만 허용한다.
- `kafka-observer`는 토픽 끝 위치와 그룹 커밋 위치를 읽는 CLI 전용 사용자다.
- Bridge 서비스는 ClusterIP다. 호스트에서는 기본적으로 `127.0.0.1:18080`에 포트
  포워딩을 열어 접근한다. Bridge 1.3.0 앞에 인증이 필요한 환경에서는 별도 게이트웨이가 HTTP 호출자
  인증을 맡는다.
- `spec.consumer.timeoutSeconds`를 생략해 비활성 소비 인스턴스 자동 삭제의 기본값
  `-1`을 사용한다. 실습에서는 인스턴스를 명시적으로 삭제한다.

## 시작 상태

`prepare.sh`는 Cluster Operator, Kafka 클러스터, 두 SCRAM 사용자, 빈 `orders`와
`restricted-orders` 토픽까지만 준비한다. KafkaBridge와 Kafka CLI Pod는 만들지 않는다.

<!-- snippet:start ch15-input-01 -->
```bash
cd examples/ch15-bridge-operations
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch15
```
<!-- snippet:end ch15-input-01 -->

준비가 중단되면 `bash cleanup.sh`로 전용 환경을 정리한 뒤 다시 시작한다.
같은 이름의 클러스터와 kubeconfig는 재사용하지 않는다.

`bridge-client`의 ACL은 정상 토픽과 소비 그룹에만 한정한다.

<!-- snippet:start ch15-bridge-user -->
<!-- code-source: path=examples/ch15-bridge-operations/manifests/users.yaml; region=ch15-bridge-user -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: bridge-client
  labels:
    strimzi.io/cluster: commerce-kafka
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
      - resource:
          type: topic
          name: orders
          patternType: literal
        operations:
          - Read
          - Write
      - resource:
          type: group
          name: delivery-http-group
          patternType: literal
        operations:
          - Read
```
<!-- snippet:end ch15-bridge-user -->

## Bridge 배포와 HTTP 응답

`KafkaBridge` 선언은 Bridge 프로세스 안의 Kafka 클라이언트가 브로커에 연결할 때 쓸
TLS 신뢰와 SCRAM 자격 증명을 지정한다. `http.port`는 Bridge 프로세스가 HTTP 요청을
받을 포트다.

<!-- snippet:start ch15-bridge -->
<!-- code-source: path=examples/ch15-bridge-operations/manifests/bridge.yaml; region=ch15-bridge -->
```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaBridge
metadata:
  name: orders-http
spec:
  replicas: 1
  bootstrapServers: commerce-kafka-kafka-bootstrap:9093
  tls:
    trustedCertificates:
      - secretName: commerce-kafka-cluster-ca-cert
        certificate: ca.crt
  authentication:
    type: scram-sha-512
    username: bridge-client
    passwordSecret:
      secretName: bridge-client
      password: password
  http:
    port: 8080
  producer:
    config:
      acks: all
  consumer:
    config:
      auto.offset.reset: earliest
```
<!-- snippet:end ch15-bridge -->

`KafkaBridge` 선언과 관찰용 Kafka CLI Pod를 적용한다. Cluster Operator는 선언을
처리해 Bridge Deployment와 Service를 만들고, Kubernetes는 Pod에서 Bridge 컨테이너를
실행한다. 마지막 `orders:0:0`은 파티션 0의 끝 오프셋이 0이므로 시작 토픽이 비었다는
뜻이다.

<!-- snippet:start ch15-input-02 -->
```bash
kubectl -n kafka apply -f manifests/bridge.yaml
kubectl -n kafka wait kafkabridge/orders-http \
  --for=condition=Ready --timeout=300s
kubectl -n kafka apply -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client \
  --for=condition=Ready --timeout=180s
kubectl -n kafka get kafkabridge,pods,service
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties --topic orders
```
<!-- snippet:end ch15-input-02 -->

별도 터미널에서 다음 명령을 실행하고 포트 포워딩을 유지한다.

<!-- snippet:start ch15-input-03 -->
```bash
cd examples/ch15-bridge-operations
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch15
kubectl -n kafka port-forward --address 127.0.0.1 \
  service/orders-http-bridge-service 18080:8080
```
<!-- snippet:end ch15-input-03 -->

별도 터미널에 `Forwarding from 127.0.0.1:18080 -> 8080`이 표시되면 원래 터미널로
돌아간다. 로컬 포트가 이미 사용 중이면 포트 포워딩이 실패한다. 이 경우
`18080:8080`의 왼쪽 값을 빈 포트(예: `28080`)로 바꾸고, 아래 `BRIDGE_URL`에도
같은 포트를 사용한다.

원래 터미널에서 HTTP 200과 `bridge_version=1.3.0`을 확인한다. 이 응답은 Bridge
프로세스가 HTTP 요청에 응답한 결과다. `KafkaBridge`의 `Ready=True`나 Pod 준비 조건만으로
이 응답과 Kafka 레코드 기록까지 성공했다고 판단하지 않는다.

<!-- snippet:start ch15-input-04 -->
```bash
export BRIDGE_URL=http://127.0.0.1:18080
curl --max-time 10 -fsS -i "$BRIDGE_URL/"
```
<!-- snippet:end ch15-input-04 -->

## 전송과 소비

주문 1001~1003을 보낸다. HTTP 200은 요청 처리가 끝났음을 나타내고, `offsets` 배열의
각 원소는 레코드별 Kafka 기록 결과를 나타낸다. 세 원소를 모두 읽어 파티션 0, 오프셋
0·1·2를 확인한다. 재실행하면 같은 키의 레코드가 추가된다.

<!-- snippet:start ch15-input-05 -->
```bash
curl --max-time 30 -fsS -i -X POST \
  "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-initial.json
```
<!-- snippet:end ch15-input-05 -->

Bridge 프로세스에 자동 커밋을 끈 `delivery-http` 소비 인스턴스를 만들면서 Kafka
컨슈머 그룹 ID로 `delivery-http-group`을 지정하고, 이 인스턴스가 토픽을 구독하게 한다. 생성
응답은 HTTP 200과 `instance_id`·`base_uri`, 구독 응답은 HTTP 204다. `base_uri`가
Kubernetes 클러스터 내부 Service 주소이면 호스트에서는 같은 경로를 포트 포워딩 주소
뒤에 붙여 사용한다.

<!-- snippet:start ch15-input-06 -->
```bash
curl --max-time 10 -fsS -i -X POST \
  "$BRIDGE_URL/consumers/delivery-http-group" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/consumer.json
export CONSUMER_URL="$BRIDGE_URL/consumers/delivery-http-group"
export CONSUMER_URL="$CONSUMER_URL/instances/delivery-http"
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/subscription" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/subscription.json
```
<!-- snippet:end ch15-input-06 -->

첫 조회에서는 컨슈머 그룹 참여와 파티션 할당만 진행돼 빈 배열을 받을 수 있다. HTTP
200과 빈 배열을 받았다면 이 조회만 반복한다. 여러 응답에 나뉜 레코드를 합쳐 주문
1001~1003의 키·값과 오프셋 0~2를 대조한다. HTTP 연결이 끊기거나 호출 시간이 초과되면
Bridge의 Kafka 컨슈머가 레코드를 가져와 현재 위치를 옮겼어도 호출자가
응답을 받지 못할 수 있다. 같은 조회가 같은 레코드를 반환한다고 가정하지 않는다.
재처리가 필요하면 기존 인스턴스의 삭제를 요청하고, 삭제
성공 또는 이미 없다는 404를 확인한 뒤 같은 그룹의 인스턴스와 구독을 다시 만든다.
유효한 커밋 위치가 있으면 그 위치에서, 아직 첫 커밋 전이면 `auto.offset.reset` 정책에
따라 다시 읽는다. 주문 이벤트의 고유 ID나 Kafka의 토픽·파티션·오프셋을 사용해 외부
시스템에 같은 처리를 다시 적용해도 결과가 중복되지 않게 한다.

<!-- snippet:start ch15-input-07 -->
```bash
curl --max-time 15 -fsS -i \
  "$CONSUMER_URL/records?timeout=1000" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
```
<!-- snippet:end ch15-input-07 -->

실습에서는 세 레코드를 모두 확인한 뒤 현재 위치를 명시적으로 커밋한다. 빈 JSON 객체는
파티션별 오프셋을 지정하지 않으므로, Bridge의 Kafka 컨슈머는 할당받은 모든 파티션에서
지금까지 조회한 결과에 따라 현재 위치를 한꺼번에 커밋한다. 운영 애플리케이션은 외부 시스템에
일부 레코드만 반영한 상태에서 이 요청을 보내지 않아야 한다. HTTP 204와 Kafka 그룹의
`CURRENT-OFFSET=3`,
`LOG-END-OFFSET=3`, `LAG=0`을 확인한다.
마지막 레코드 오프셋 2와 다음에 읽을 위치 3을 구분한다.

<!-- snippet:start ch15-input-08 -->
```bash
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/offsets" \
  -H 'Content-Type: application/vnd.kafka.v2+json' -d '{}'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties \
  --group delivery-http-group --describe
```
<!-- snippet:end ch15-input-08 -->

## 인스턴스 삭제 뒤 같은 그룹에서 재개

인스턴스를 삭제하면 Bridge 프로세스 메모리의 소비 인스턴스와 구독이 사라진다.
삭제 요청에는 HTTP 204가, 예전 URL로 보낸 조회 요청에는 404가 돌아온다. Kafka의 그룹 커밋 위치와 토픽 레코드는
삭제되지 않는다. 운영에서 비활성 만료를 설정해도 HTTP 클라이언트는 404를 받으면
인스턴스와 구독을 다시 만들어야 한다.

<!-- snippet:start ch15-input-09 -->
```bash
curl --max-time 10 -fsS -i -X DELETE "$CONSUMER_URL"
curl --max-time 10 -sS -i "$CONSUMER_URL/records" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
```
<!-- snippet:end ch15-input-09 -->

주문 1004를 추가한다. 응답의 레코드 오프셋은 3이다.

<!-- snippet:start ch15-input-10a -->
```bash
curl --max-time 30 -fsS -i -X POST \
  "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-resume.json
```
<!-- snippet:end ch15-input-10a -->

같은 Kafka 컨슈머 그룹 ID와 소비 인스턴스 이름으로 다시 만들고 구독한다.

<!-- snippet:start ch15-input-10b -->
```bash
curl --max-time 10 -fsS -i -X POST \
  "$BRIDGE_URL/consumers/delivery-http-group" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/consumer.json
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/subscription" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/subscription.json
```
<!-- snippet:end ch15-input-10b -->

다음 조회만 반복해 주문 1004, 오프셋 3을 확인한다. 이전 세 건을 다시 읽지 않는
결과가 Kafka에 저장된 그룹 커밋 위치 3에서 재개했다는 근거다.

<!-- snippet:start ch15-input-10c -->
```bash
curl --max-time 15 -fsS -i \
  "$CONSUMER_URL/records?timeout=1000" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
```
<!-- snippet:end ch15-input-10c -->

네 번째 레코드를 읽은 뒤 다시 커밋한다. 그룹 커밋 위치와 토픽 끝 오프셋은 4, 지연은
0이어야 한다. 이 값으로 Kafka의 소비 위치는 확인할 수 있지만 외부 시스템의 처리 결과는 알 수 없다.

<!-- snippet:start ch15-input-11 -->
```bash
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/offsets" \
  -H 'Content-Type: application/vnd.kafka.v2+json' -d '{}'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties \
  --group delivery-http-group --describe
```
<!-- snippet:end ch15-input-11 -->

## HTTP 요청 오류와 Kafka 오류 구분

지원하지 않는 Content-Type은 Bridge 프로세스가 내부 Kafka 프로듀서에 레코드를 넘기기
전에 거부한다. 오류 본문을 보기 위해 `curl -f`를 사용하지 않는다. 응답에서 HTTP 400과
`error_code=400`을 확인한다.

<!-- snippet:start ch15-input-12 -->
```bash
curl --max-time 10 -sS -i -X POST "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: text/plain' \
  --data-binary @data/produce-resume.json
```
<!-- snippet:end ch15-input-12 -->

다음 요청의 HTTP 형식은 유효하지만 `bridge-client`에는 `restricted-orders` 쓰기
권한이 없다. HTTP 200은 Bridge가 요청 처리를 끝냈음을 나타낼 뿐, 모든 레코드가 Kafka에
기록됐음을 보장하지 않는다. `offsets`의 레코드 결과에 `error_code=500`과
`Not authorized to access topics`가 있다. Bridge 로그의
`TOPIC_AUTHORIZATION_FAILED`는 Kafka 브로커가 권한을 거부했음을 보여 준다. CLI의
`restricted-orders:0:0`은 거부된 레코드가 저장되지 않았다는 결과다.

<!-- snippet:start ch15-input-13 -->
```bash
curl --max-time 30 -sS -i -X POST \
  "$BRIDGE_URL/topics/restricted-orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-resume.json
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties --topic restricted-orders
kubectl -n kafka logs deployment/orders-http-bridge --tail=80
```
<!-- snippet:end ch15-input-13 -->

## 환경 정리와 재실행

포트 포워딩 터미널에서 Ctrl-C를 누른 뒤 정리한다. 이 명령은 `strimzi-ch15` 클러스터와
전용 kubeconfig만 삭제한다. 이미 정리한 상태에서 다시 실행해도 다른 클러스터를
삭제하지 않는다.

<!-- snippet:start ch15-input-14 -->
```bash
bash cleanup.sh
unset KUBECONFIG BRIDGE_URL CONSUMER_URL
```
<!-- snippet:end ch15-input-14 -->

전송, 조회, 커밋을 부분적으로 반복하면 레코드 수와 위치가 달라진다. 기본 결과를
다시 확인하려면 정리 후 준비부터 실행한다. 준비나 정리가 실패하면 출력된 대상과
남은 전용 리소스를 확인하고, 원인을 해결한 뒤 같은 정리 명령을 다시 실행한다.
