# Fixture Cache

Perforce 기반 CI에서 테스트용 ZIP 번들을 입력 해시로 조회하고 재사용하는 FastAPI 스켈레톤입니다. SQLite는 번들과 배포의 참조를 저장하고, ZIP은 같은 VM의 Docker 볼륨에 보관합니다.

## 디렉터리 구조

```text
Dejavu/
├── compose.yaml          # 루트에서 서비스, 포트, 영속 볼륨 관리
├── backend/
│   ├── main.py           # FastAPI와 ZIP 업로드·다운로드
│   ├── Dockerfile
│   └── requirements.txt
├── database/
│   ├── schema.sql        # SQLite 테이블과 인덱스 초기화
│   └── store.py          # SQLite 연결, 트랜잭션, 조회·갱신
├── docs/
└── scripts/
```

SQLite는 FastAPI 프로세스에서 열고, 실제 DB와 ZIP은 Compose의 `cache-data` 볼륨에 저장합니다. 한 로컬 볼륨에 API 프로세스 하나를 실행합니다. 기존 DB는 첫 시작 시 WAL 모드로 전환합니다.

## 실행

Docker Engine과 Compose가 있는 VM에서 프로젝트 루트로 이동한 뒤 실행합니다. `BIND_IP`를 VM의 인트라넷 IP로 설정하면 해당 인터페이스에서만 포트를 엽니다. 예제의 `0.0.0.0`은 모든 IPv4 인터페이스에 바인딩합니다.

```sh
cp .env.example .env
# .env의 두 토큰에 각각 openssl rand -hex 32 출력값을 설정
docker compose up -d --build
curl -fsS http://127.0.0.1:18080/health
```

특정 인터페이스에 바인딩했다면 위 헬스 체크의 주소도 해당 IP로 바꿉니다. Worker 두 곳과 후속 테스트 서버에서 각각 `http://<VM_IP>:18080/health`를 확인합니다. OpenAPI 화면은 `http://<VM_IP>:18080/docs`에 있습니다.

컴포넌트 이름, 실제 IP, 토큰, Perforce 경로, 원본 파일은 사내에서 설정합니다. 샘플 포트는 Jenkins와 겹치지 않도록 18080으로 정했습니다. 같은 Docker 볼륨을 유지하면 서비스 재시작 후에도 번들과 DB가 남습니다.

ZIP 누락이나 크기 불일치가 감지되면 사용 등록은 `404`를 반환합니다. 기존 ZIP을 같은 키에 재업로드하면 원래 SHA-256과 일치할 때 복구됩니다. 서비스 시작 시와 매시간 참조가 끊긴 ZIP을 자동 정리합니다. 기존 ZIP이 있는데 DB가 없으면 볼륨을 확인하고 백업에서 복구한 뒤 다시 시작합니다.

## 샘플 검증

```sh
# .env 값을 현재 셸에 로드하거나 해당 환경 변수를 직접 지정
set -a
. ./.env
set +a
python3 scripts/smoke.py http://127.0.0.1:18080
python3 scripts/smoke.py http://127.0.0.1:18080 --downloads 10
python3 scripts/smoke.py http://127.0.0.1:18080 --downloads 100
```

샘플은 합성 데이터로 약 20MB ZIP을 만들고 캐시 미스, 동시 발행, 동일 키 덮어쓰기 거절, 임대 갱신·충돌·해제를 확인합니다. `--downloads`는 한 클라이언트에서 같은 배포로 시작할 병렬 다운로드 수입니다(기본 3). 각 응답을 스트리밍하면서 SHA-256을 검증하고 가장 오래 걸린 시간을 출력합니다. 샘플 번들은 일반 보존 정책을 따릅니다.

이미지 빌드 후 다음 명령으로 임시 DB와 ZIP을 사용하는 복구·임대·동시성 회귀 테스트를 실행합니다.

```sh
docker run --rm --network none -v "$PWD/tests:/app/tests:ro" fixture-cache:local python -m unittest discover -s tests -v
```

## 사내 반입

사내에서 이미지 빌드가 가능하면 `PYTHON_IMAGE`와 pip 패키지 공급 경로를 승인된 미러에 맞춥니다. 인터넷 없이 실행할 경우 대상 VM의 CPU 아키텍처에 맞게 빌드한 `fixture-cache:local` 이미지를 승인된 경로로 반입한 뒤 `docker load`와 `docker compose up -d --no-build --pull never`를 사용합니다.

예제는 내부 HTTP로 시작합니다. 토큰이 평문으로 전달되므로 실제 자격 증명과 사내 데이터를 사용할 때는 사내 TLS 종단을 적용하거나 서비스에 인증서를 구성하세요. 방화벽에서 사용할 Worker와 테스트 서버만 허용합니다. 토큰은 Jenkins Credentials 등 사내 비밀 저장소에서 공급할 수 있습니다.

[아키텍처와 Jenkins 연동 계약](docs/architecture.md)
