# 9장 구성 변경과 일상 유지보수 실습

이 예제는 Strimzi 리소스의 선언을 바꾸고 결과를 확인하는 운영 절차를 실행한다. 조정을
멈춘 동안 새 선언이 저장되지만 실제 Kafka 클러스터에 반영되지 않는 상태부터 확인한다.
이어 Cluster CA 인증서 갱신과 키 교체가 클라이언트에 미치는 영향, PVC 요청량과 실제
파일시스템의 확장, node-local 볼륨을 사용하는 브로커 노드의 계획된 유지보수를 차례로
확인한다. 각 단계에서는 Kubernetes 리소스 상태와 함께 ISR, 파티션별 offset, 새
이벤트의 정확한 내용을 판정한다.

## 실행 조건과 저장소 선택

- Strimzi 1.4.0, Apache Kafka 4.4.0
- kind 0.33.0, Kubernetes 1.36.4 고정 노드 이미지
- Docker를 실행할 수 있는 Linux 컨테이너 환경
- macOS ARM64에서 Colima에 CPU 4개와 메모리 8GiB를 할당해 검증했다.
- `docker`, `kind`, `kubectl`, `jq`, `openssl`, Bash, `base64`, `shasum`, `mktemp`

준비 스크립트를 실행하기 전에 `jq --version`, `openssl version`,
`command -v base64 shasum mktemp`를 확인한다. 필요한 설치는
[부록 A의 장별 추가 도구](../appendix-a/README.md#장별-추가-도구)를 따른다.

전용 클러스터는 `strimzi-ch09-maintenance`, 네임스페이스는 `kafka`와 `openebs`,
kubeconfig는 이 디렉터리의 `.kubeconfig`다. 컨트롤 플레인 1개와 워커 3개를 만들고,
브로커와 컨트롤러 역할을 겸하는 Kafka Pod 3개를 워커마다 하나씩 둔다. `orders`는 3개
파티션, 복제 계수 3, `min.insync.replicas=2`다. 6장의 최종 보안 상태인 SCRAM
프로듀서, mTLS 컨슈머, 최소 ACL을 준비 단계에서 재현한다. Cluster Operator와 CLI
Pod는 컨트롤 플레인에 고정해 워커 유지보수 중에도 조정 주체와 검증 클라이언트를
유지한다.

볼륨 확장에는 고정한 OpenEBS Rawfile LocalPV 0.15.1을 쓴다. 이 드라이버는
pre-v1/experimental 단계이며 hostname에 묶인 노드 로컬 볼륨을 만든다. ext4 온라인
확장과 원래 노드로 복귀해야 하는 제약을 작은 kind 환경에서 재현하려고 선택했다.
운영 환경에 일반적으로 권장하는 스토리지는 아니다. 렌더링 원본과 체크섬은 [vendor/README.md](vendor/README.md)에
기록했다.

<!-- snippet:start ch09m-input-01 -->
```bash
cd examples/ch09-maintenance
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch09-maintenance
```
<!-- snippet:end ch09m-input-01 -->

같은 이름의 kind 클러스터, kubeconfig, 실행 상태 파일이 있으면 준비 스크립트는
재사용하거나 삭제하지 않고 중단한다. 준비는 Rawfile의 컨트롤러/노드 Pod뿐 아니라 워커별
`CSIStorageCapacity`가 나타날 때까지 기다린다. 초기 수렴 전에 Kafka를 만들면 PVC가
스케줄되지 않을 수 있다. 준비가 끝나면 PVC 3개의 요청량과 상태 용량이 512Mi이고,
Kafka Pod의 `df -B1` 용량, ISR 3, SCRAM 쓰기와 mTLS 읽기가 모두 확인된 상태다.

## 1. 변경 전후의 비교 기준과 조정 중단·재개

적용 명령의 성공만으로 운영 변경을 판정하지 않는다. 이 실습은 다음 네 층을 함께 본다.

| 층 | 확인할 값 | 이 값만으로 부족한 이유 |
|---|---|---|
| 선언 | CR `generation`, desired storage/config | Kubernetes API 서버가 선언을 저장한 결과일 뿐이다 |
| 조정 | `observedGeneration`, condition, event, Pod UID | 조정 진행과 재시작을 설명하지만 Kafka 결과는 아니다 |
| Kafka | 토픽 설정, ISR, 파티션별 끝 offset | 레코드 내용과 클라이언트 신뢰는 보여 주지 않는다 |
| 서비스 | 인증된 프로듀서·컨슈머의 새 이벤트 왕복 | 어떤 선언과 복제 상태에서 성공했는지 함께 기록해야 한다 |

먼저 안정 상태의 generation과 Kafka Pod UID를 저장한다. 조정을 멈추고 로그 보존 검사
간격을 240초로 바꾸면 `generation`은 증가하지만 `observedGeneration`과 UID는 그대로여야
한다.

<!-- snippet:start ch09m-input-02 -->
```bash
bash snapshot-change.sh before-pause
kubectl -n kafka annotate kafka commerce-kafka \
  strimzi.io/pause-reconciliation=true
kubectl -n kafka apply -f changes/kafka-retention-scan.yaml
bash verify-paused.sh before-pause
```
<!-- snippet:end ch09m-input-02 -->

pause는 Kafka 리소스 전체의 조정을 멈춘다. 오래 유지하면 인증서 갱신과 다른 필요한
조정도 밀리므로 변경을 검토하는 짧은 구간으로 사용한다. 변경 내용을 검토한 다음 annotation을
제거하고 observedGeneration이 현재 generation에 도달할 때까지 기다린다. Kafka 4.3에서
`log.retention.check.interval.ms`의 update mode는 read-only다. `verify-resumed.sh`는
브로커 0, 1, 2의 순차 롤링으로 Pod UID 3개가 모두 바뀌었는지, 각 브로커에 정확한 설정값이
반영됐는지, ISR과 실제 송수신이 정상인지 확인한다.

<!-- snippet:start ch09m-input-03 -->
```bash
kubectl annotate kafka commerce-kafka \
  strimzi.io/pause-reconciliation- -n kafka
bash verify-resumed.sh before-pause
```
<!-- snippet:end ch09m-input-03 -->

`maintenanceTimeWindows`는 사용자가 제출한 모든 CR 변경을 예약하는 기능이 아니다.
Strimzi가 관리하는 인증서의 자동 갱신과 그에 따른 롤링을 허용된 UTC 창에 배치한다.
창 길이는 조정 주기보다 길어야 한다. 아래의 `force-renew`와 `force-replace`도 window가
설정돼 있다면 다음 window 안의 조정에서 처리된다. 이 실습은 기다리는 시간을 없애고
인증서 전이를 직접 관찰하려고 window를 설정하지 않는다.

## 2. Cluster CA 인증서 갱신과 키 교체

Cluster CA 인증서 갱신은 같은 개인 키로 새 자체 서명 인증서를 만든다. 시작 인증서
fingerprint, 공개 키 hash, CA cert/key generation, live Pod UID와 기존 클라이언트
신뢰 파일을 저장한 다음 cert Secret에 강제 갱신 annotation을 단다.

<!-- snippet:start ch09m-input-04 -->
```bash
bash record-ca.sh before-renew
kubectl -n kafka annotate secret commerce-kafka-cluster-ca-cert \
  strimzi.io/force-renew=true --overwrite
bash verify-ca.sh renew before-renew
bash verify-roundtrip.sh ca-renew-001 ca-renew
```
<!-- snippet:end ch09m-input-04 -->

Secret fingerprint 하나만 바뀌었다고 갱신이 끝난 것은 아니다. `verify-ca.sh`는 cert
generation이 1 증가하고 key generation과 공개 키 hash는 유지됐는지, annotation이
처리됐는지 확인한다. 이어 실행 중인 모든 Kafka 관련 Pod와 StrimziPodSet이 원하는 Pod의
cert/key generation, node certificate Secret 3개와 실제 PEM, 이전 CA 항목 제거를
대조한다. 기존 신뢰 파일로 Kafka에 다시 연결하고 새 이벤트를 왕복해야 갱신이 끝난다.

키 교체는 신뢰 묶음을 먼저 배포한 뒤 새 키가 서명한 서버 인증서로 전환하는 여러
롤링 단계를 거칠 수 있다. 첫 Pod UID 변경이나 일부 브로커의 새 issuer만 보고 끝났다고
판정하지 않는다. 최종 세대와 노드 인증서가 예상과 일치하고 이전 CA가 제거된 뒤에는 이전 신뢰 파일로
연결을 시도하면 TLS 인증서 오류로 거부돼야 한다. 그 다음 현재 CA를 애플리케이션 신뢰 파일에 배포하고
재접속한다.

<!-- snippet:start ch09m-input-05 -->
```bash
bash record-ca.sh before-replace
kubectl -n kafka annotate secret commerce-kafka-cluster-ca \
  strimzi.io/force-replace=true --overwrite
bash verify-ca.sh replace before-replace
bash refresh-trust.sh
bash verify-roundtrip.sh ca-replace-001 ca-replace
```
<!-- snippet:end ch09m-input-05 -->

이 순서는 최종 전환 뒤 이전 신뢰의 실패를 확인하려고 의도적으로 현재 CA 배포를 늦춘
실험이다. 운영의 무중단 전환 순서로 사용하지 않는다. Strimzi의 갱신 기간에는 Cluster CA
Secret에 이전 CA와 새 CA가 함께 들어갈 수 있다. 키 교체를 요청하기 전에 Secret 변경을
감지해 모든 클라이언트에 배포하고 truststore를 다시 적재할 자동화와 변경 창을 준비한다. 전환
묶음이 나타나면 모든 CA 인증서를 truststore에 넣고 새 연결을 확인하며, 서버 인증서 전환과
이전 CA 제거까지 오류율을 관찰한다. `maintenanceTimeWindows`는 교체 시작 시각을 조정하지만
외부 클라이언트의 truststore 갱신을 대신하거나 전환 중간에 수동 승인 단계를 만들지는 않는다.

이 실습에서는 최종 전환 뒤 클라이언트 Pod가 이전 신뢰 파일로 연결하지 못하고 현재 CA로 재접속하는 것만 확인했다. 여러
클라이언트에 전환 묶음을 배포하는 과정은 실행하지 않았다. mTLS 사용자의 인증서는 clients
CA가 서명하므로 Cluster CA 키 교체와는 별개의 수명 주기를 가진다.

## 3. PVC와 실제 파일시스템 확장

확장 전에 StorageClass의 `allowVolumeExpansion=true`, CSI provisioner, PVC와 PV의
Bound 상태를 확인한다. `storage-snapshot.sh`는 NodePool desired size, PVC request와
status capacity, 활성 condition, Pod의 `df -B1`, kubelet volume stats, PV와 node,
Pod UID를 한 줄씩 저장한다.

<!-- snippet:start ch09m-input-06 -->
```bash
bash storage-snapshot.sh before-expand
kubectl -n kafka apply -f changes/node-pool-expanded.yaml
bash wait-storage-expanded.sh before-expand
bash storage-snapshot.sh after-expand
```
<!-- snippet:end ch09m-input-06 -->

확장이 끝나려면 PVC 3개의 request/status가 512Mi에서 768Mi로 바뀌고 마운트한 파일시스템
3개의 실제 용량도 바이트 단위로 확인했을 때 모두 늘어야 한다. `Resizing` 또는 `FileSystemResizePending`이 남아 있으면
기다린다. Strimzi 1.4.0은 PVC가 `FileSystemResizePending=True`일 때 해당 Pod의
파일시스템 확장 롤링을 요청한다. Rawfile ext4가 온라인으로 먼저 확장되면 Pod를 교체하지
않고 확장이 끝날 수 있으므로 UID와 resize event를 실제 결과로 남긴다. 마지막에는
ISR 3과 새 이벤트 왕복을 다시 판정한다. PVC 요청량이나 kubelet 통계만 증가한 결과를
파일시스템 확장 성공으로 기록하지 않는다.

## 4. 노드 로컬 저장소에서 계획된 노드 유지보수

Pod 2가 있는 worker와 그 PVC/PV/nodeAffinity를 기록한 뒤 노드를 drain한다. drain
명령은 성공해도 교체 Kafka Pod는 다른 worker로 이동하지 못한다. PV는 원래 hostname에
고정되고, 나머지 두 worker에는 required Pod anti-affinity에 맞는 빈 자리도 없다.
스크립트는 Pending과 FailedScheduling의 PV node affinity 원인, ISR 2, minISR 2에서
새 레코드의 정확한 왕복을 확인한다.

<!-- snippet:start ch09m-input-07 -->
```bash
bash drain-node.sh 2
bash verify-second-eviction.sh 1
```
<!-- snippet:end ch09m-input-07 -->

첫 drain의 성공과 Kafka 복제본 3개의 회복은 서로 다른 완료 조건이다. 복제본이 2개인
동안 Kafka PDB의 `disruptionsAllowed=0`은 두 번째 브로커 축출을 막는다. 이때 0이 아닌
종료 코드가 예상 결과이며 스크립트는 곧바로 두 번째 노드를 uncordon한다. `Ready=False`나
Pending 자체를 무조건 실패로 해석하지 않고, 계획한 상태 변화인지, 제한 시간을 넘겼는지,
ISR과 이벤트 내용이 예상과 다른지 구분한다.

첫 워커는 cordon한 채 kind의 해당 워커 Docker 컨테이너만 재시작한다. 이 조작은
물리 호스트 장애 시험이 아니라 계획된 Kubernetes 노드 재시작의 실습 모형이다.
`StartedAt` 변경,
Kubernetes Node와 Rawfile DaemonSet 복귀, Kafka Pod가 여전히 Pending인 상태를 확인한
뒤 uncordon한다. Kafka Pod는 같은 hostname과 같은 PV로 돌아와야 하며, backing file의
정확한 loop mapping, 확장된 `df`, ISR 3과 새 레코드를 다시 확인한다.

<!-- snippet:start ch09m-input-08 -->
```bash
bash restart-maintenance-node.sh
bash recover-maintenance-node.sh
```
<!-- snippet:end ch09m-input-08 -->

이 결과는 이동 가능한 CSI 볼륨의 drain 성공을 증명하지 않는다. 실제 운영에서 노드를
비우려면 스토리지의 topology·attach/mount 동작, 여유 노드, affinity, RF/minISR,
유지보수 예산을 함께 설계해야 한다.

## 실패 진단과 재실행

| 관찰 | 먼저 구분할 동작 |
|---|---|
| generation 증가, observedGeneration 정지 | 의도한 pause인지 Cluster Operator 오류인지 |
| CA Secret 변경, 브로커 issuer 혼재 | 키 교체의 중간 롤링인지 완료인지 |
| PVC request/status 증가, `df` 불변 | CSI 컨트롤러의 볼륨 확장과 노드의 파일시스템 확장 |
| drain 성공, Kafka Pod Pending | drain API 완료와 PV/affinity에 따른 복제본 미복구 |
| 컨슈머 타임아웃 | TLS/ACL 문제인지, 잘못 고른 partition·offset인지 |

스크립트는 명령 exit code를 먼저 확인하고 출력 문자열을 판정한다. 파티션 0, 1, 2의
offset을 모두 비교해 정확히 한 파티션만 1 증가했는지 확인한 뒤 그 partition의 이전
offset에서 레코드 한 건을 읽어 원문과 비교한다. 실패 뒤 출력 일부가 정상처럼 보여도
성공으로 사용하지 않는다.

부분 실패 뒤에는 상태를 임의로 되감지 않는다. 이벤트와 condition을 보존한 채 원인을
확인하고 `bash cleanup.sh`로 전용 환경을 지운 다음 처음부터 실행한다. 전체 명령은
[commands.sh](commands.sh)에 순서대로 모았으며 참조용이라 통째로 실행하면 exit 1로
중단한다.

## 정리

<!-- snippet:start ch09m-input-09 -->
```bash
bash cleanup.sh
unset KUBECONFIG
```
<!-- snippet:end ch09m-input-09 -->

정리 스크립트는 Kafka를 먼저 삭제한다. 기록한 PV가 각각 삭제됐는지, 해당 worker에서
그 PV의 backing file이 사라졌는지, `losetup -j` 결과가 비었는지 확인한다. 그 다음 Rawfile manifest와 두
네임스페이스, 전용 kind 클러스터, kubeconfig와 실행 상태를 삭제한다. `losetup -D`나
광범위한 loop 삭제를 사용하지 않으며 다른 클러스터와 Docker 이미지 캐시는 건드리지
않는다.
