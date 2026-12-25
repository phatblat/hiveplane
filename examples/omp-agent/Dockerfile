FROM python:3.12-slim

ARG OMP_VERSION=v19.8.14
ARG TARGETARCH

RUN set -eux; \
    case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
        amd64) arch="x64" ;; \
        arm64) arch="arm64" ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH:-unknown}" >&2; exit 1 ;; \
    esac; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl; \
    tmpdir="$(mktemp -d)"; \
    trap 'rm -rf "${tmpdir}"' EXIT; \
    base_url="https://github.com/can1357/oh-my-pi/releases/download/${OMP_VERSION}"; \
    curl -fsSL -o "${tmpdir}/omp-linux-${arch}" "${base_url}/omp-linux-${arch}"; \
    curl -fsSL -o "${tmpdir}/SHA256SUMS.txt" "${base_url}/SHA256SUMS.txt"; \
    (cd "${tmpdir}" && grep -E "  omp-linux-${arch}\$" SHA256SUMS.txt | sha256sum -c -); \
    install -m 0755 "${tmpdir}/omp-linux-${arch}" /usr/local/bin/omp; \
    apt-get purge -y --auto-remove curl; \
    rm -rf /var/lib/apt/lists/*

RUN addgroup --system --gid 1000 app && adduser --system --uid 1000 --ingroup app app

WORKDIR /app

COPY agent.py /app/agent.py

ENV HOME=/tmp/omp-home \
    OMP_BIN=/usr/local/bin/omp \
    PYTHONUNBUFFERED=1

USER 1000:1000

CMD ["python3", "/app/agent.py"]
