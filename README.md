# Strimzi 책 실습 예제

[English](README.en.md)

Kubernetes에서 Strimzi로 Apache Kafka를 설치하고 운영하는 책의 1~18장 예제입니다.
실습 기준은 Strimzi 1.4.0, Apache Kafka 4.4.0, kind 0.33.0, Kubernetes 1.36.4입니다.

[영문판 《Operating Apache Kafka® with Strimzi™》 · Leanpub](https://leanpub.com/strimzikafka)

```bash
git clone --branch strimzi-1.4.0-kafka-4.4.0-r2 https://github.com/swoogi/strimzi-book-example.git
cd strimzi-book-example
```

[부록 A의 환경 준비](examples/appendix-a/README.md)에서 Docker 연결과 CLI 버전을 확인한 뒤
[1장 첫 Kafka 클러스터](examples/ch01-first-cluster/README.md)를 시작하세요.
특정 장을 실습하려면 [전체 장 목록](examples/README.md)에서 고르세요.
각 장의 시작 명령은 위에서 이동한 저장소 루트를 기준으로 합니다.
17장의 이전 계획 계산은 클러스터를 만들지 않고 Python 3으로 실행할 수 있습니다.
기본 사례와 처리량을 바꾼 사례의 명령은 [17장 계산 예제](examples/ch17-migration-planning/README.md)에 있습니다.
