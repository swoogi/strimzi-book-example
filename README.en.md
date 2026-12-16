# Strimzi book examples

[한국어](README.md)

Use the labs in Chapters 1–18 to deploy and operate Apache Kafka on Kubernetes with Strimzi.
This edition uses Strimzi 1.4.0, Apache Kafka 4.4.0, kind 0.33.0, and Kubernetes 1.36.4.

[Operating Apache Kafka® with Strimzi™ on Leanpub](https://leanpub.com/strimzikafka)

```bash
git clone --branch strimzi-1.4.0-kafka-4.4.0-r3 https://github.com/swoogi/strimzi-book-example.git
cd strimzi-book-example
```

Start in [Appendix A](examples/appendix-a/README.en.md) to check your Docker connection and CLI versions.
Then follow [Chapter 1](examples/ch01-first-cluster/README.en.md) to create a cluster and send your first three messages.
Each lab's first command assumes you are in the repository root.

Use the [lab index](examples/README.en.md) to jump to any chapter. If you want to start without a cluster,
the [Chapter 17 planning exercise (Korean)](examples/ch17-migration-planning/README.md) uses Python 3
to compare a baseline migration estimate with a different throughput assumption.
