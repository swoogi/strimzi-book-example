# Strimzi 1.1.0 실습 설치 파일

`operator.yaml`은 Strimzi 1.1.0 공식 Cluster Operator 설치 YAML을 바탕으로 한다.
11장의 출발 Operator와 CRD를 설치한다. 업그레이드 단계에서 이 리소스를 교체한다.
[목표 버전 설치 파일](../../../common/strimzi-1.3.1/README.md)

- 원본: [Strimzi 1.1.0 설치 YAML](https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.1.0/strimzi-cluster-operator-1.1.0.yaml)
- 체크섬과 변경 목록: [SOURCE.json](SOURCE.json)
- 라이선스: [Apache License 2.0](LICENSE)

ServiceAccount를 참조하는 네임스페이스를 `myproject`에서 `kafka`로 바꾸고,
Cluster Operator의 메모리 상한을 512Mi로 설정했다.
그 밖의 리소스와 이미지 매핑은 공식 1.1.0 설치 파일을 유지한다.
