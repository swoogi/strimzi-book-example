# Strimzi 1.4.0 공통 설치 파일

`operator.yaml`은 Strimzi 1.4.0의 공식 Cluster Operator 설치 YAML을 바탕으로 한다.
CRD, RBAC, ServiceAccount, ConfigMap과 Operator Deployment를 포함한다.
새로 설치할 때는 kind 클러스터의 `kafka` 네임스페이스에 이 파일을 적용한다.
다른 장의 실행 결과가 필요하지 않으며, 이 공통 디렉터리도 예제와 함께 제공한다.

- [Strimzi 1.4.0 공식 설치 YAML](https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.4.0/strimzi-cluster-operator-1.4.0.yaml)
- [출처·체크섬·변경 목록](SOURCE.json)
- [Apache License 2.0](LICENSE)

권한 바인딩 7곳의 ServiceAccount 네임스페이스를 `myproject`에서 `kafka`로 변경했다.
Operator의 메모리 상한은 512Mi로 맞췄다. 나머지 리소스 설정은 공식 기본값이며
CPU 요청 200m·상한 1000m, 메모리 요청 384Mi다. Operator는 자신이 설치된
네임스페이스를 감시한다. 설치할 때 `-n kafka`를 지정해 권한 바인딩과 일치시킨다.

신규 클러스터에서는 본문의 `kubectl create -f`와 `rollout status` 명령으로 설치와
준비 상태를 확인한다. 11장은 같은 설치 파일로 기존 Operator와 CRD를 교체하며,
단계마다 Operator·Kafka의 실행 상태를 확인한다. [11장 업그레이드 실습](../../ch11-upgrades/README.md)
