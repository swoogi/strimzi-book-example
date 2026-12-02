# Rawfile LocalPV 고정 사본

`rawfile-localpv-0.15.1.yaml`은 OpenEBS Rawfile LocalPV 0.15.1 Helm chart를 다음
값으로 렌더링한 실습용 고정 사본이다.

- 원본: `https://github.com/openebs/rawfile-localpv/releases/download/v0.15.1/rawfile-localpv-0.15.1.tgz`
- 원본 SHA-256: `3107fbe473f64de9ae84aae3677d395daa19d22049dd12ade0e5cda037b90169`
- 렌더링 도구: Helm 3.18.6
- 릴리스 이름·네임스페이스: `ch09-rawfile`, `openebs`
- 끈 선택 기능: snapshot, API server, metrics, analytics

이 드라이버는 pre-v1/experimental 단계다. 이 장에서는 ext4 온라인 확장과 node-local
복구 경계를 재현하는 폐기 가능한 kind 실습에만 사용한다. 운영 스토리지 선택 근거로
일반화하지 않는다. 프로젝트 라이선스는 `LICENSE`에 보존했다.
