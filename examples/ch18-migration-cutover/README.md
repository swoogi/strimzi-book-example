# 18장 실습: Kafka 전환 리허설과 복귀 판정

현재 환경(as-is)은 Strimzi가 관리하지 않는 기존 Kafka이고, 이전 후 환경(to-be)은
Kubernetes에서 실행하고 Strimzi로 관리할 새 Kafka다. 기존 클러스터가 소스이고 새
클러스터가 대상인 16장의 단방향 복제를 전용 환경에 재현한다. 교육용 프로듀서와 컨슈머를
멈췄다가 다시 시작하면서 언제 소스로 복귀할 수 있는지 확인한다. 대상에서 이벤트를 읽고
소비 위치를 커밋한 뒤 새 이벤트를 쓴다. 두 클러스터의 데이터를 대조해 왜 접속 주소만
되돌려서는 안 되는지 살펴본다.

## 사전 조건과 고정 사양

- Docker, kind, kubectl, Bash와 OpenSSL이 필요하다.
  준비 전에 `openssl version`을 확인하고, 없으면
  [부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.
- Strimzi 1.4.0, 대상 Kafka와 MM2 4.4.0, kind 0.33.0, Kubernetes 1.36.4를 사용한다.
- 전용 kind 클러스터 `strimzi-ch18`, 네임스페이스 `kafka`, 이 디렉터리의
  `.kubeconfig`와 `.state`만 만들고 정리한다.
- 소스는 Strimzi 밖에서 관리하는 `apache/kafka:4.3.1` 정적 KRaft Deployment이며
  mTLS와 ACL을 사용한다. 대상 Kafka는 Kubernetes에서 실행되고 Strimzi Operator가
  관리하며, TLS·SCRAM과 단순 권한 부여를 사용한다.
- 소스 토픽 `orders`와 대상 토픽 `legacy.orders`에는 각각 파티션이 세 개 있다.
  컨슈머 그룹은 `shipping`이다. 오프셋 동기화 내부 토픽과 체크포인트 내부 토픽은 대상에 있다.
- 교육용 프로듀서는 정해진 배치를 보내고 승인을 받으면 `KafkaProducer`를 열어 둔 채 대기한다.
  교육용 컨슈머도 정해진 범위만 읽고 명시적으로 커밋한 뒤 파티션을 `pause`하고 `poll`을 계속해
  그룹 heartbeat를 유지한다. 이 상태는 연속 부하 시험이나 업무 애플리케이션이 아니다.
- 리허설에서 멈추는 프로듀서는 제공한 `source-producer` 하나다. 운영의 모든 기존
  프로듀서와 재시도 경로를 차단했다는 증거로 일반화하지 않는다.

17장의 300GiB, 8MiB/s, 600초·900초는 운영 계획을 세울 때 가정한 값이다.
이 실습에서 쓰는 레코드 18건으로 해당 용량과 시간 목표를 검증할 수는 없다.

## 준비와 전환 전 상태

준비 스크립트는 두 Kafka 클러스터와 보안 정보, 빈 토픽, MM2를 구성하고 교육용 클라이언트
Deployment의 복제본 수를 0으로 설정한다. 이때는 이벤트를 쓰거나 `shipping`의 소비 위치를
커밋하지 않는다. 전환 여부도 아직 판단하지 않는다.

<!-- snippet:start ch18-command-prepare -->
```bash
cd examples/ch18-migration-cutover
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch18
```
<!-- snippet:end ch18-command-prepare -->

다음 명령을 독자가 실행해야 전환 전 상태가 완성된다. 프로듀서는 event-001~006을 세
파티션에 두 건씩 쓰고 대기한다. 컨슈머는 여섯 건을 실제로 읽어 각 파티션의 다음 위치
2를 `commitSync`한 뒤 활성 상태로 대기한다. MM2가 대상의 파티션별 끝 위치와 비활성
그룹 커밋을 각각 2로 맞춘다. 이 복제 정렬은 전환 승인이나 대상 서비스의 실제
소비·쓰기가 아니다.

<!-- snippet:start ch18-command-start-source -->
```bash
bash start-source-apps.sh
```
<!-- snippet:end ch18-command-start-source -->

## 보류와 대상 활동 전 복귀

MM2만 0으로 줄여 장애를 주입한다. `stop-source.sh`는 컨슈머 종료와 그룹 커밋 2를 먼저
확인한 뒤, 살아 있는 프로듀서에 마지막 배치 `boundary-A`를 명시적으로 요청한다.
`event-007`~`event-009`의 브로커 ACK와 소스 끝 위치 3을 확인한 후 프로듀서를 종료한다.

<!-- snippet:start ch18-command-hold -->
```bash
bash pause-replication.sh
bash stop-source.sh first
bash assess-cutover.sh hold
bash verify-hold-gates.sh
```
<!-- snippet:end ch18-command-hold -->

이때 소스는 파티션별 끝 위치 3·그룹 커밋 2이고 대상은 끝 위치 2·변환된 그룹 커밋 2다.
판정은 `HOLD`다. 대상 소비와 쓰기 도구는 각각 종료 상태 1로 거부되고, 토픽 끝 위치·
그룹 커밋·레코드는 바뀌지 않아야 한다.

이 장에서 제공 도구로 직접 복귀하는 상태는 `HOLD:HOLD:NONE`이다. 프로듀서는 복귀 확인
배치 `event-010`~`event-012`를 각 파티션 오프셋 3에 쓰고 대기한다. 컨슈머는 이전 커밋
2부터 `event-007`~`event-012`를 실제로 읽어 다음 위치 4를 커밋한 뒤 다시 heartbeat를
유지한다. MM2를 재개하고 대상 레코드·비활성 그룹 커밋·체크포인트가 4까지 맞는지 확인한다. 최종 진행 승인과
MM2 중지를 마친 `PROCEED:CUTOVER_READY:NONE`에서는 이 도구가 거부하며, 운영 경계와
라우팅에 맞춘 별도 복귀 절차가 필요하다.

<!-- snippet:start ch18-command-safe-return -->
```bash
bash resume-source.sh
```
<!-- snippet:end ch18-command-safe-return -->

## 최종 경계와 진행 판정

다시 컨슈머를 종료해 그룹 커밋 4를 확인하고, 프로듀서가 마지막 배치 `boundary-B`의
`event-013`~`event-015`를 각 파티션 오프셋 4에 승인받아 쓴 뒤 종료한다. 소스·대상 끝
위치 5와 15개 전체 key/value,
파티션·오프셋이 같고, 최신 체크포인트가 소스 다음 위치 4를 대상 다음 위치 4로 매핑하며,
대상 그룹이 비활성이어야 한다.

마지막으로 실제 애플리케이션 자격 증명을 검사한다. 자동 데이터 대조에는 읽기 전용
`target-observer`를 사용한다. 업무 계정 `target-shipping`은 `shipping` 그룹에 참여하지
않는 수동 파티션 읽기와 그룹 조회를 수행하고 자동 커밋을 끈다. 따라서 업무 처리나 그룹
커밋을 시작하지 않는다. 다른 업무 계정 `target-writer`는 파티션별 토픽 끝 위치 조회로
TLS·SCRAM과 메타데이터 접근을 확인한다. 이어 Strimzi Operator가 현재 선언 세대의
`KafkaUser`에 정확한 토픽 `Write` ACL을 반영했는지 대조한다. 실제 쓰기는 첫 대상 쓰기에서
확인한다. 모두 통과해야 `PROCEED`이며 그 뒤 MM2를 중지한다.

최종 평가를 시작하면 이전 `PROCEED`를 먼저 무효화한다. 접속 검사가 실패하면 상태는
`ASSESSING_FINAL:NONE:NONE`에 머물고 `proceed-cutover.sh`는 거부한다. 자격 증명을
바로잡은 뒤 `assess-cutover.sh final`을 다시 실행해 전체 판정을 통과해야 한다.

<!-- snippet:start ch18-command-final-gate -->
```bash
bash stop-source.sh final
bash assess-cutover.sh final
bash proceed-cutover.sh
```
<!-- snippet:end ch18-command-final-gate -->

깨끗한 토픽에서는 소스와 대상 숫자가 우연히 같다. 일반 판정 근거는 숫자 자체의 동등이
아니라 최신 체크포인트가 변환한 위치와 다음 기대 이벤트다.

## 대상 소비와 신규 쓰기

전환 승인을 받은 뒤 대상 `shipping`은 체크포인트가 가리킨 다음 이벤트 `event-013`~`event-015`를
실제로 읽고 세 파티션의 다음 위치 5를 명시 커밋한다. 이 Kafka 출력은 외부 배송 업무
완료 증거가 아니다. 소비 커밋이 확인된 뒤에만 대상 프로듀서가 `event-016`~`event-018`을 대상
오프셋 5에 쓴다.

<!-- snippet:start ch18-command-target-activity -->
```bash
bash consume-target.sh
bash write-target.sh
```
<!-- snippet:end ch18-command-target-activity -->

결과는 소스 끝 위치 5, 대상 끝 위치 6이다. 대상에는 `event-016`~`event-018`이 있고 기존
클러스터에는 없다. 새 클러스터가 이 이벤트의 원본이 되었고, 소스 그룹 커밋은 4, 대상
그룹 커밋은 5로 두 그룹의 상태도 갈라졌다.

<!-- snippet:start ch18-command-divergence -->
```bash
bash verify-divergence.sh
```
<!-- snippet:end ch18-command-divergence -->

복귀 도구는 종료 상태 1로 거부하고 Kafka 상태를 바꾸지 않는다. 이후 복귀에는 역복제,
업무 결과 확인, 중복·누락 조정과 별도 승인이 필요하다. 새 클러스터에서 기존 클러스터로
역복제하면 새 클러스터가 복제 소스이고 기존 클러스터가 복제 대상이 된다. 이 실습은
역복제, Connect 이전, 외부 DB 보상과 기존 환경 폐기를 실행하지 않는다.

## 반복과 정리

이벤트 전송 단계는 기대 끝 위치를 검사해 순서가 다르거나 이미 다음 단계로 진행했으면
거부한다. Pod 재시작만으로 마지막 배치가 전송되지 않으며 명시적인 경계 요청이
필요하다. 모든 대기는 시간 제한이 있고 오류 출력과 종료 상태를 보존한다.

<!-- snippet:start ch18-command-cleanup -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch18-command-cleanup -->

정리는 전용 `strimzi-ch18`, kubeconfig와 생성 인증서만 삭제한다. 다른 kind 클러스터,
Docker 이미지, 저장소 파일은 지우지 않는다. 같은 정리를 다시 실행해도 성공한다.
실습 정리는 운영 소스 Kafka 폐기 승인이 아니다.
