# Strimzi 1.1.0 실습 설치 파일

`operator.yaml`은 Strimzi 1.1.0 공식 Cluster Operator 설치 YAML을 바탕으로 한다.
이 파일은 이전 판의 11장 실습을 위해 보관한다. 이번 판의 11장에서는
[Strimzi 1.3.1](../../../common/strimzi-1.3.1/README.md)을 설치한 뒤
[1.4.0](../../../common/strimzi-1.4.0/README.md)으로 올린다.

- 원본: [Strimzi 1.1.0 설치 YAML](https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.1.0/strimzi-cluster-operator-1.1.0.yaml)
- 체크섬과 변경 목록: [SOURCE.json](SOURCE.json)
- 라이선스: [Apache License 2.0](LICENSE)

ServiceAccount를 참조하는 네임스페이스를 `myproject`에서 `kafka`로 바꾸고,
Cluster Operator의 메모리 상한을 512Mi로 설정했다.
그 밖의 리소스와 이미지 매핑은 공식 1.1.0 설치 파일을 유지한다.
