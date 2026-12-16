# 장별 실습

[English](README.en.md)

각 장의 README에 준비 조건, 실행 순서, 정리 방법이 있다. 11장은 Strimzi 1.3.1과 Kafka 4.3.1에서 Strimzi 1.4.0과 Kafka 4.4.0으로 업그레이드한다. 15장은 HTTP Bridge 1.3.0을 사용한다.

| 장 | 실습 |
|---|---|
| 1장 | [첫 Kafka 클러스터](ch01-first-cluster/README.md) |
| 2장 | [Operator 관리 모델](ch02-operator-model/README.md) |
| 3장 | [클러스터 설계](ch03-cluster-design/README.md) |
| 4장 | [클라이언트와 리스너](ch04-client-listeners/README.md) |
| 5장 | [토픽과 데이터 정책](ch05-topic-management/README.md) |
| 6장 | [KafkaUser와 접속 보안](ch06-users-security/README.md) |
| 7장 | [메트릭과 모니터링](ch07-metrics-monitoring/README.md) |
| 8장 | [상태 판단과 알림](ch08-signals-alerts/README.md) |
| 9장 | [구성 변경과 일상 유지보수](ch09-maintenance/README.md) |
| 10장 | [용량과 재배치](ch10-capacity-rebalancing/README.md) |
| 11장 | [Strimzi와 Kafka 업그레이드](ch11-upgrades/README.md) |
| 12장 | [Operator와 Kafka 장애 진단](ch12-troubleshooting/README.md) |
| 13장 | [스토리지 장애와 데이터 복구](ch13-storage-recovery/README.md) |
| 14장 | [Kafka Connect 운영](ch14-connect-operations/README.md) |
| 15장 | [HTTP Bridge 운영](ch15-bridge-operations/README.md) |
| 16장 | [MirrorMaker 2 복제 운영](ch16-replication/README.md) |
| 17장 | [기존 환경 이전 계획 사례 계산](ch17-migration-planning/README.md) |
| 18장 | [전환 리허설과 운영 인수](ch18-migration-cutover/README.md) |

[부록 A 설치 스크립트](appendix-a/README.md)와 [공통 실습 코드](common/README.md)는
함께 사용하는 자료다. 17장에서는 사례에서 가정한 입력값으로 계산 결과를 검산한다. 18장에서는 소량의
데이터로 HOLD·소스 복귀·재전환을 실습하고 대상에서 활동을 시작한 뒤에는 복귀가 거부되는지 확인한다.
