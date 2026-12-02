# Strimzi 1.3.0 공통 설치 파일

`operator.yaml`은 Strimzi 1.3.0의 공식 Cluster Operator 설치 YAML을 바탕으로 한다.
CRD, RBAC, ServiceAccount, ConfigMap과 Operator Deployment를 포함한다.
각 장은 새 kind 클러스터의 `kafka` 네임스페이스에 이 파일을 적용한다.
다른 장의 실행 결과가 필요하지 않으며, 이 공통 디렉터리도 예제와 함께 제공한다.

- 원본: [Strimzi 1.3.0 설치 YAML](https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.3.0/strimzi-cluster-operator-1.3.0.yaml)
- 출처·체크섬·변경 목록: [SOURCE.json](SOURCE.json)
- 라이선스: [Apache License 2.0](LICENSE), Strimzi 프로젝트 배포 자료.

권한 바인딩의 ServiceAccount 네임스페이스를 `myproject`에서 `kafka`로 변경했다.
Operator의 메모리 상한은 512Mi로 맞췄다. 나머지 리소스 설정은 공식 기본값이며
CPU 요청 200m·상한 1000m, 메모리 요청 384Mi다. Operator는 자신이 설치된
네임스페이스를 감시한다. 다른 네임스페이스에 그대로 설치하면 권한이 맞지 않는다.

본문의 `kubectl create -f`와 `rollout status` 명령으로 설치하고 준비를 확인한다.
신규 실습용 설치 파일이며 기존 Operator를 지우거나 설치 방식을 전환하는 절차가 아니다.
업그레이드는 대상 버전의 공식 절차에 따라 별도로 수행한다.
