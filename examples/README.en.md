# Chapter labs

[한국어](README.md)

Each chapter guide lists prerequisites, commands, checks, and cleanup steps. Start with
[Appendix A](appendix-a/README.en.md) to prepare your environment. Chapter 1 is available in English;
the links for Chapters 2–18 currently open the Korean guides.

| Chapter | Lab |
|---|---|
| 1 | [Deploy your first Kafka cluster](ch01-first-cluster/README.en.md) |
| 2 | [Understand how the Operator reconciles resources](ch02-operator-model/README.md) |
| 3 | [Design node pools and storage](ch03-cluster-design/README.md) |
| 4 | [Configure listeners and client connections](ch04-client-listeners/README.md) · [Host client setup and troubleshooting in English](ch04-client-listeners/README.en.md) |
| 5 | [Manage topics and data policies](ch05-topic-management/README.md) |
| 6 | [Configure Kafka users and access controls](ch06-users-security/README.md) |
| 7 | [Collect metrics and monitor Kafka](ch07-metrics-monitoring/README.md) |
| 8 | [Interpret signals and configure alerts](ch08-signals-alerts/README.md) |
| 9 | [Change configuration and perform routine maintenance](ch09-maintenance/README.md) |
| 10 | [Scale brokers and rebalance partitions](ch10-capacity-rebalancing/README.md) · [Verify a refreshed proposal in English](ch10-capacity-rebalancing/README.en.md) |
| 11 | [Upgrade Strimzi and Kafka](ch11-upgrades/README.md) |
| 12 | [Diagnose Operator and Kafka failures](ch12-troubleshooting/README.md) |
| 13 | [Recover from storage failures](ch13-storage-recovery/README.md) |
| 14 | [Operate Kafka Connect](ch14-connect-operations/README.md) |
| 15 | [Operate the HTTP Bridge](ch15-bridge-operations/README.md) |
| 16 | [Replicate data with MirrorMaker 2](ch16-replication/README.md) |
| 17 | [Estimate a migration using a worked example](ch17-migration-planning/README.md) |
| 18 | [Rehearse the cutover and hand over operations](ch18-migration-cutover/README.md) |

Chapter 11 upgrades from Strimzi 1.1.0 and Kafka 4.2.0 to Strimzi 1.3.1 and Kafka 4.3.1.
Chapter 15 uses HTTP Bridge 1.2.1. Chapter 17 checks migration assumptions without running a cluster.
Chapter 18 uses a small dataset to rehearse putting a cutover on hold, returning to the source, and
cutting over again. It also checks that a return to the source is refused after activity on the target.

The chapters share the [common lab files (Korean)](common/README.md).
