# 2장: Strimzi의 선언과 조정 과정 이해하기

새 kind 클러스터에서 Cluster Operator의 설치 위치와 감시 범위를 분리하고, CRD·CR·
생성 객체·실제 Kafka 상태의 관계를 조사한다. 정상 토픽 변경, 감시 범위 밖 선언,
지원하지 않는 파티션 감소와 복구를 실제 상태로 대조한다. 본문 설명은
책 2장을 따른다.

## 준비와 시작 상태

- Docker로 Linux 컨테이너를 실행할 수 있어야 하며 Bash, kind 0.33.0, kubectl
  1.36.4를 사용한다. 도구 설치와 Docker 연결 점검은
  [부록 A](../appendix-a/README.md)를 따른다.
- Kubernetes 1.36.4, Strimzi 1.3.1, Kafka 4.3.1을 사용한다. 작성 환경은 macOS
  ARM64의 Colima Docker VM 4 CPU·약 8GiB다. 같은 절차를
  [WSL2 검증 환경](../appendix-a/README.md#wsl2-실행-검증)에서도 실행했다.
- 클러스터는 `strimzi-ch02-model`, 컨텍스트는 `kind-strimzi-ch02-model`이다.
  전용 연결 파일은 이 디렉터리의 `.kubeconfig`다.
- Cluster Operator는 `strimzi-system`에 설치하고 `kafka`만 감시한다. Kafka와
  Entity Operator는 `kafka`에 둔다. 감시 범위 밖 사례에는 `outside`를 사용한다.
- 단일 브로커·컨트롤러 겸용 노드와 5Gi PVC를 사용한다. 물리 호스트 장애에 대한
  가용성이나 장기 보존, 성능을 확인하는 구성이 아니다.
- 초기 `orders` 토픽은 파티션 1개, 복제 계수 1, `retention.ms=3600000`이다.
  준비 스크립트는 메시지 3건을 보내고 같은 내용을 소비해 시작 데이터를 확인한다.

1장에서는 빈 환경에서 kind 클러스터와 Operator, Kafka 관련 리소스를 차례로 구성한다.
이 장에서는 `prepare.sh`가 조사할 시작 상태를 만든다. 1장의 `first-kafka`와 이 장의
`model-kafka`는 각 장에서 같은 역할을 맡지만 서로 다른 클러스터에 존재한다. 장별
클러스터와 연결 파일을 격리하려고 이름을 나눴다. 이 장의 JSON 메시지 3건도 독립 입력
묶음을 식별하기 위한 입력이며 메시지 스키마 변경을 실습하는 단계가 아니다.

`prepare.sh`는 새 클러스터를 만들고 제공된 고정 Strimzi 설치 파일의 네임스페이스 참조를
`strimzi-system`으로 바꾸어 적용한다. 이어 `kafka`의 RoleBinding을 적용하고 Cluster
Operator의 `STRIMZI_NAMESPACE`를 `kafka`로 설정한다. `Kafka` 리소스의
`spec.entityOperator`에서 Topic Operator와 User Operator를 활성화하지만 KafkaUser CR은
만들지 않는다. 사용자 인증과 권한은 6장의 범위다.

준비 단계는 이 장에서 관찰할 토픽 변경, 감시 범위 밖 CR 생성, 실패 주입과 복구를
미리 수행하지 않는다. 같은 이름의 kind 클러스터나 기존 `.kubeconfig`가 있으면
재사용하거나 삭제하지 않고 중단한다. 이전 실행의 대상을 확인한 뒤 `cleanup.sh`로
정리하고 다시 시작한다.

저장소 루트에서 다음 명령을 실행한다. 준비가 끝나면 화면에 표시된 연결 명령을 같은
터미널에 복사해 실행한다.

<!-- snippet:start ch02m-input-01 -->
```bash
cd examples/ch02-operator-model
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch02-model
```
<!-- snippet:end ch02m-input-01 -->

정상 완료 문구에는 Cluster Operator의 감시 네임스페이스, `orders`의 초기 설정,
메시지 3건의 전송·소비 결과가 표시된다. 실패하면 스크립트가 전체 Pod, Kafka 리소스,
이벤트와 Cluster Operator 로그를 보여 준다. 일부 리소스가 남을 수 있으므로 오류를
확인한 뒤 이 장의 정리 스크립트를 실행한다.

## 직접 수행할 작업

본문의 순서대로 다음 작업을 수행한다.

1. CRD의 `scope`와 `kafka` 네임스페이스의 CR, 담당 Operator를 조회한다.
2. 초기 `orders`의 선언·최신 세대·Ready·실제 Kafka 값을 확인한 뒤 파티션 2개와
   `retention.ms=7200000`으로 정상 변경한다.
3. `inspect-scope.sh`로 설치 네임스페이스, 감시 설정, RoleBinding과 서비스
   계정 권한을 대조한다.
4. 같은 `KafkaTopic` 파일을 먼저 `outside`에 적용한다. 15초의 관찰 구간 뒤
   `inspect-outside-topic.sh`로 CR 저장, 빈 상태, 실제 토픽 부재를 확인한다.
   이 사례는 감시와 RBAC 조건을 모두 만족하지 않으므로 두 결과를 함께 본다.
5. `outside`의 CR을 삭제하고 같은 파일을 `kafka`에 적용한다. `Ready=True`와 실제
   `outside-orders` 토픽 생성을 확인한다. 이동은 감시와 권한을 함께 만족시킨다.
6. 파티션을 1개로 줄이는 선언을 저장하고 `Ready=False`, `NotSupported`, 실제 파티션
   2개 유지와 Topic Operator 로그를 확인한다. Kubernetes 이벤트는 없을 수 있다.
7. 파티션 2개 선언으로 복구한다. 최신 세대가 `Ready=True`이고 실제 설정이 유지되며
   준비 단계의 메시지 3건을 다시 읽을 수 있어야 한다.
8. `inspect-owners.sh`로 레이블 선택과 ownerReferences를 구분하고, 여러 관리 주체의
   감시 범위를 겹치지 않게 정하는 이유를 확인한다.

`manifests` 디렉터리에는 같은 리소스의 단계별 파일이 있으므로 디렉터리 전체를 한 번에
적용하지 않는다. `commands.sh`는 본문 명령을 태그별로 모은 참조 파일이며 통째로
실행하면 중단한다.

## 판정 기준

| 사례 | Kubernetes API와 상태 | 실제 Kafka |
|---|---|---|
| 초기 `orders` | `generation`/`observedGeneration` 1/1, `Ready=True` | 파티션 1, `retention.ms=3600000` |
| 정상 변경 | `generation`과 `observedGeneration`이 같고 `Ready=True` | 파티션 2, `retention.ms=7200000` |
| `outside` 저장 | CR은 보이나 `observedGeneration`과 `Ready`가 없음 | `outside-orders`가 없음 |
| 위치 수정 | `kafka`에서 `generation`/`observedGeneration` 1/1, `Ready=True` | `outside-orders` 파티션 1 |
| 파티션 감소 | `generation`과 `observedGeneration`이 같고 `Ready=False`, `reason=NotSupported` | `orders` 파티션 2와 보존 설정 유지 |
| 복구 | `generation`과 `observedGeneration`이 같고 `Ready=True` | 설정 유지, 기존 메시지 3건 조회 |

`kubectl apply`의 성공은 API 서버가 선언을 저장했다는 뜻이다. 감시 범위 밖 CR에는
Ready 대기를 사용하지 않는다. Operator가 보지 않는 객체의 대기 시간 초과만 확인해도
왜 처리되지 않았는지는 알 수 없기 때문이다. 설치 위치, 감시 설정, 서비스 계정 권한,
CR 상태와 실제 Kafka를 함께 대조한다.

## 보조 스크립트와 실패 진단

모든 보조 스크립트는 전용 kubeconfig와 고정 컨텍스트를 사용한다. 조회와 대기만
수행하며 CR 적용, 복구, 메시지 주입이나 삭제를 숨겨서 실행하지 않는다.

| 스크립트 | 조회 내용 |
|---|---|
| `inspect-scope.sh` | Cluster Operator·Entity Operator 위치와 감시 설정, RoleBinding, `kafka`·`outside` 권한 |
| `inspect-owners.sh` | Kafka Pod와 StrimziPodSet의 ownerReferences, CR의 레이블 연결 |
| `inspect-topic.sh` | `orders` 선언·상태와 실제 파티션·동적 설정 |
| `inspect-outside-topic.sh` | 전체 네임스페이스의 CR, `outside` 상태와 실제 토픽 부재 |
| `wait-topic.sh ready\|not-ready` | 호출 시점의 세대 처리와 정확한 Ready 조건 |

`wait-topic.sh`는 대기 시작 뒤 다른 터미널에서 `orders`를 변경하면 최종 세대 대조에서
실패한다. `not-ready`의 정상 종료는 예상한 실패 상태를 관찰했다는 뜻이며 변경 성공을
뜻하지 않는다.

| 증상 | 먼저 확인할 대상 |
|---|---|
| 준비 중 Operator가 Ready가 아님 | `strimzi-system`의 Deployment·Pod, 이미지 다운로드, Cluster Operator 로그 |
| Kafka가 Ready가 아님 | `kafka`의 Kafka 상태, Pod·PVC, 이벤트와 Cluster Operator 로그 |
| 토픽 상태가 갱신되지 않음 | CR 네임스페이스, Topic Operator의 `STRIMZI_NAMESPACE`, 레이블 선택 조건, 서비스 계정 권한 |
| Ready=False | 최신 `generation`/`observedGeneration`, condition의 `reason`·`message`, Topic Operator 로그 |
| CR 상태와 실제 Kafka가 다름 | 최신 세대 처리 여부, Kafka CLI 조회 성공 여부, 대상 클러스터 레이블 |

조회 실패를 빈 결과처럼 처리하지 않는다. `inspect-outside-topic.sh`도 Kubernetes API나
Kafka CLI 조회가 실패하면 비정상 종료한다. Topic Operator 로그에 오류가 있어도 관련
Kubernetes 이벤트가 없을 수 있으므로 이벤트만으로 조정 성공을 판단하지 않는다.

## 정리와 재실행

다음 명령은 `strimzi-ch02-model`과 전용 `.kubeconfig`를 삭제한다. 클러스터 안의
Kafka 데이터, `strimzi-system`·`kafka`·`outside` 리소스도 모두 사라진다. 다른 kind
클러스터, 예제 파일과 Docker 이미지 캐시는 유지한다.

<!-- snippet:start ch02m-input-13 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch02m-input-13 -->

삭제 실패 시 `.kubeconfig`를 남기므로 원인을 해결하고 다시 실행한다. 이미 정리된
상태에서 반복 실행해도 다른 환경을 변경하지 않는다. 처음부터 다시 실험할 때는 정리를
완료한 뒤 `prepare.sh`를 실행한다.
