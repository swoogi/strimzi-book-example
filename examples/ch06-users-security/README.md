# 6장 KafkaUser와 접속 보안 실습

이 예제는 클라이언트와 Kafka 브로커 사이의 통신을 TLS로 보호하고, SCRAM과 mTLS
KafkaUser를 실제 클라이언트 설정에 연결한다. 정상 송수신을 기준으로 서버 신뢰 실패,
틀린 암호로 인한 인증 실패, ACL 거부를 구분한다. 필요한 권한을 잠시 추가했다가
다시 회수해 최소 권한만 남긴다.

## 실행 조건과 시작 상태

- Strimzi 1.4.0, Apache Kafka 4.4.0
- kind v0.33.0, Kubernetes v1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- macOS ARM64에서 Colima에 CPU 4개와 메모리 8GiB를 할당해 검증했다.
- `docker`, `kind`, `kubectl`, Bash, `mktemp`; 호스트 접속 단계에서 Python 3.8~3.14와 `venv`·`pip`

전용 클러스터 이름은 `strimzi-ch06-users-security`, 컨텍스트는
`kind-strimzi-ch06-users-security`, 네임스페이스는 `kafka`다. 연결 파일은 이
디렉터리의 `.kubeconfig`다. Kafka CLI는 `kafka-client` Pod 안에서 실행한다.

단일 kind 노드에 컨트롤러 1개와 브로커 1개를 배치하고 `orders`의 복제 계수도 1로
둔다. TLS·인증·ACL 관계를 확인하기 위한 최소 구성이며 가용성이나 복제 장애를
검증하는 환경이 아니다.

`prepare.sh`는 무인증 내부 클라이언트 리스너 `plain:9092`, 빈 `orders` 토픽과 CLI
Pod까지 준비한다. 애플리케이션 KafkaUser, 애플리케이션 자격 증명·ACL, 입력 레코드는
만들지 않는다. 보안 리스너 전환과 사용자 선언은 아래 단계에서 직접 수행한다.

<!-- snippet:start ch06s-input-01 -->
```bash
cd examples/ch06-users-security
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch06-users-security
```
<!-- snippet:end ch06s-input-01 -->

같은 이름의 클러스터나 전용 kubeconfig가 있으면 준비 스크립트는 기존 대상을
재사용하거나 삭제하지 않고 중단한다. 실패 뒤 일부 환경이 남으면 원인을 확인한 다음
`bash cleanup.sh`로 이 장의 전용 환경만 정리한다.

## 실행 순서와 판정값

1. `changes/kafka-secured.yaml`을 적용한다. `plain:9092`를 제거하고 TLS를 사용하는
   `scram:9093`, `mtls:9094`와 simple authorization을 추가한다. 이 변경은 브로커
   롤링을 일으킬 수 있다. 현재 generation과 observedGeneration이 같고 Ready가
   `True`가 된 뒤 Service 포트와 9092 클라이언트 접속 실패를 확인한다.
2. SCRAM `order-writer`와 mTLS `delivery-reader` KafkaUser를 적용한다. writer는
   `orders`의 `Write`, reader는 `orders`의 `Read`와 `delivery` 그룹의 `Read`만
   가진다. 두 CR의 generation과 observedGeneration이 같고 Ready가 `True`인지,
   Secret에는 어떤 키가 있는지 확인한다.
3. `configure-clients.sh`가 Secret 값을 표준 출력이나 호스트 파일로 내보내지 않고
   Pod의 `/tmp/security`에 mode 0600 파일로 만든다. cluster CA는 두 리스너의 서버
   인증서를 신뢰하는 데 사용하고, SCRAM JAAS와 mTLS 인증서·개인 키는 각 사용자
   인증에 사용한다.
4. `verify-normal.sh`가 빈 토픽의 끝 offset을 확인하고 SCRAM writer로 고유 메시지
   2건을 동기 전송한다. 끝 offset이 2 증가한 뒤 mTLS reader가 `delivery` 그룹으로
   같은 2건을 정확히 읽어야 한다. 한 번만 실행하며 부분 실패 뒤에는 새 전용
   클러스터로 다시 시작한다.
5. 서버 신뢰 설정과 SCRAM 암호를 차례로 잘못 지정한다. 각 스크립트는 실패 검증용
   고유 메시지 1건의 전송을 시도한다. 프로듀서가 비정상 종료하고 예상한 계층에서
   오류가 발생하며 전송 전후의 끝 offset이 같아야 한다. 조회 전용 명령이 아니다.
6. 서버 신뢰와 SCRAM 암호 실패 뒤 올바른 `writer.properties`를 다시 선택한다.
   SCRAM으로 고유 메시지 1건을 보내고 mTLS `delivery` 그룹으로 같은 메시지를 읽어
   정상 설정으로 복구됐는지 확인한다. 암호를 재발급하거나 ACL을 바꾸지 않는다.
7. mTLS reader의 무단 쓰기를 실행한다. 정상 인증서를 사용해도 `orders`의
   `Write`가 없으므로 `TopicAuthorizationException`이 나고 offset은 유지돼야 한다.
8. reader에 `Write`를 임시로 추가한다. KafkaUser의 generation과 observedGeneration이
   같고 Ready가 `True`가 된 뒤 mTLS로 메시지 1건을 쓴다. 끝 offset이 1 증가하고 메시지 내용이
   입력과 일치하는지 확인한다.
9. 원래 reader 선언을 다시 적용해 `Write`를 회수한다. `delivery` 그룹이 새 메시지를
   읽고, 같은 mTLS 쓰기 시도가 다시 `TopicAuthorizationException`으로 거부되며
   offset이 유지돼야 한다.

`order-writer`는 `enable.idempotence=true`인 프로듀서로 실행하며 literal `orders`
`Write`만으로 Kafka 4.4.0의 동기 전송을 확인한다. ACL 거부를 토픽 작업에서 분명히
관찰하려고 reader의 일회성 프로듀서 설정에만 idempotence를 끈다. 이 설정을 운영
프로듀서의 일반 권장값으로 사용하지 않는다.

## 호스트 TLS·SCRAM 경로 이어서 확인하기

위 9단계를 끝내고 `orders`의 끝 offset이 4일 때 진행한다. 이 추가 단계는 기존
`scram:9093`, `mtls:9094`를 유지한 채 별도 `cluster-ip` `hosttls:9095`를 만든다.
부트스트랩 인증서와 브로커 0 인증서 모두 `localhost` 이름을 포함한다.
`host-reader`는 SCRAM 사용자이며 `orders`의 `Read`와 `host-delivery` 그룹의
`Read`만 가진다. 독자는 `changes/kafka-hosttls.yaml`과
`manifests/host-reader.yaml`의 리스너·ACL을 확인하고 적용한다.

```bash
kubectl -n kafka apply -f changes/kafka-hosttls.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
kubectl -n kafka apply -f manifests/host-reader.yaml
bash wait-user.sh host-reader
```

새 터미널 두 개에서 각각 아래 명령을 실행한 채 둔다. 첫째는 부트스트랩 Service,
둘째는 브로커 0 Service로 가는 전용 포워드다. `--address localhost`는 이 컴퓨터의
로컬 바인딩만 사용한다. 준비 스크립트는 포워드를 실행한 상태로 유지하지 않는다.

```bash
cd examples/ch06-users-security
kubectl --kubeconfig .kubeconfig --context kind-strimzi-ch06-users-security \
  -n kafka port-forward --address localhost \
  svc/commerce-kafka-kafka-hosttls-bootstrap 19095:9095
```

```bash
cd examples/ch06-users-security
kubectl --kubeconfig .kubeconfig --context kind-strimzi-ch06-users-security \
  -n kafka port-forward --address localhost \
  svc/commerce-kafka-brokers-hosttls-0 19096:9095
```

기존 실습 터미널에서 호스트 클라이언트를 준비한다. Python 설치·확인은
[부록 A](../appendix-a/README.md#장별-추가-도구)를
따른다. 스크립트는 4장의 해시 고정 `kafka-python==3.0.2`를 별도 가상 환경에
설치하고, Cluster CA·실패 비교용 Clients CA·두 SCRAM 암호만 Secret에서 읽어
`.host-client-state`에 저장한다. 이 디렉터리는 mode 0700, 파일은 0600이며
값을 출력하지 않는다. `ssl_check_hostname=True`를 유지한다.

```bash
bash prepare-host-client.sh
.host-client-venv/bin/python host-client.py runtime
.host-client-venv/bin/python host-client.py metadata
bash verify-host-write.sh normal
```

호스트 클라이언트는 `localhost:19095`에 접속해 인증한 뒤 메타데이터에서 broker 0의 주소로
`localhost:19096`을 받아야 한다. 정상 쓰기는 offset 4→5, 별도 `host-delivery` 그룹의 같은 레코드
읽기로 판정한다. 다음 네 명령은 각각 실패 검증용 입력을 실제로 쓰려고 시도한 뒤 전송 전후의 끝
offset이 5로 유지되는지 검사한다. 각 시도 앞뒤에 정상 메타데이터 조회로 터널과 기준
자격 증명이 살아 있음을 확인한다.

```bash
bash verify-host-rejected-write.sh wrong-trust
bash verify-host-rejected-write.sh wrong-hostname
bash verify-host-rejected-write.sh wrong-password
bash verify-host-rejected-write.sh denied-write
bash verify-host-write.sh recovery
```

잘못된 CA는 `CERTIFICATE_VERIFY_FAILED`, IP 이름은 `IP address mismatch`,
읽기 사용자의 쓰기는 `TopicAuthorizationFailed`가 근거다. `kafka-python`은 틀린
SCRAM 암호 뒤 마지막에 `KafkaTimeoutError`만 낼 수 있으므로, 그 오류만으로
인증 실패라고 판단하지 않는다. 스크립트는 바로 그 시도의 시작·종료 시각 사이
브로커 `HOSTTLS-9095` 로그에서 SCRAM-SHA-512 invalid credentials를 찾아야
통과한다. 이 시간에는 다른 인증 실패 클라이언트를 함께 실행하지 않는다. 정상
복구는 올바른 writer가 다음 레코드를 보내 offset 5→6이 되고 독립 reader가
그 레코드를 읽는 것으로 확인한다.

## Secret 접근 권한과 Kafka ACL 구분

Kubernetes Secret의 base64 데이터는 암호화가 아니다. Secret을 읽는 Kubernetes
RBAC 권한과 Kafka에서 토픽·그룹을 사용하는 ACL은 별개의 권한 체계다. KafkaUser를
만들어도 애플리케이션 ServiceAccount나 RoleBinding이 자동으로 생기지 않는다.
운영 배포에서는 각 워크로드가 자기 Secret만 읽도록 Kubernetes 권한을 따로 제한한다.

내부 단계는 하나의 폐기 가능한 CLI Pod에서 두 사용자를 비교한다. 그 단계의
SCRAM 암호와 JAAS, mTLS 개인 키는 호스트에 저장하지 않고 화면에도 출력하지
않는다. 호스트 단계는 필요한 CA와 SCRAM 암호를 장 전용 비공개 파일에 보관하고
정리 시 삭제한다. Pod와 전용 클러스터를 삭제하면 `/tmp/security`의 파생 파일도
함께 사라진다.

TLS 호스트 이름 검증은 끄지 않는다. 클라이언트는 같은 네임스페이스의 짧은 Service DNS
`commerce-kafka-kafka-bootstrap`로 접속하고
`ssl.endpoint.identification.algorithm=https`를 유지한다. Kafka 리소스 상태에는 정규화된
주소 `commerce-kafka-kafka-bootstrap.kafka.svc`가 나타난다. IP나 다른 별칭을
사용하면 CA를 신뢰하더라도 인증서 SAN과 이름이 맞지 않아 실패할 수 있다.

## 실패 진단

| 관찰 | 막힌 단계 | 먼저 확인할 값 |
|---|---|---|
| `SSLHandshakeException`, `PKIX path building failed` | TLS 서버 신뢰 | cluster CA 파일, 접속 이름, 인증서 체인 |
| `SaslAuthenticationException`, invalid credentials | SCRAM 사용자 인증 | 리스너 방식, 사용자 이름·암호 Secret 연결 |
| `TopicAuthorizationException: [orders]` | Kafka 권한 부여 | 인증된 사용자, 토픽 이름, 필요한 작업 ACL |

`kubectl apply` 성공은 선언이 API에 저장됐다는 뜻이다. Kafka와 KafkaUser의 현재
`generation`과 `observedGeneration`이 같고 Ready가 `True`인지 확인한 뒤 실제 Kafka
클라이언트 결과를 확인한다. TLS 실패를 ACL 추가로 해결하거나 권한 거부를 피하려고 TLS 호스트 이름
검증을 끄지 않는다.

전체 명령은 [commands.sh](commands.sh)에 본문 순서로 정리돼 있다. 이 파일은 참조용이라
통째로 실행하면 중단한다.

## 정리

이전 버전에서 가상환경 설치가 중단되어 `.host-client-venv`의 소유 표식이 없다면
경로와 내용을 먼저 확인한다. 해당 실습에서 만든 디렉터리임을 확인했으면 사용하지
않는 이름으로 옮겨 보관한 뒤 준비를 다시 실행한다.

포트 포워드 터미널 두 곳에서 각각 `Ctrl+C`로 종료한 뒤 정리한다.

<!-- snippet:start ch06s-input-11 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch06s-input-11 -->

정리 스크립트는 전용 kind 클러스터와 그 안의 사용자·Secret·토픽 데이터·PVC,
이 디렉터리의 `.kubeconfig` 및 소유 표식이 있는 `.host-client-venv`와
`.host-client-state`를 삭제한다. 다른 kind 클러스터와 Docker 이미지 캐시는
삭제하지 않는다. 클러스터 삭제에 실패하면 kubeconfig를 보존해 원인을 조사할 수 있게
한다.
