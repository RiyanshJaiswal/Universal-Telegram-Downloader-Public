# syntax=docker/dockerfile:1
FROM python:3.15.3-slim AS python-base

# Some OCI SDK dependencies publish source distributions for Python 3.15.
# Build their wheels here so the production image does not need a compiler.
FROM python-base AS wheel-builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY requirements.txt .
RUN python -m pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

FROM python-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ffmpeg \
       streamlink \
       ca-certificates \
       curl \
       nodejs \
       gosu \
    && rm -rf /var/lib/apt/lists/*

# ffmpeg package provides both ffmpeg and ffprobe. Node.js evaluates GoFile's
# client-side WT generator in a VM context; this is not an OS security boundary.
# The helper receives a minimal environment, but it has no filesystem isolation.
RUN ffmpeg -version >/dev/null 2>&1 \
    && ffprobe -version >/dev/null 2>&1 \
    && streamlink --version >/dev/null 2>&1 \
    && node --version >/dev/null 2>&1

RUN groupadd --system app && useradd --system --gid app --home-dir /home/app --create-home app
RUN install -d -o app -g app /data

WORKDIR /app
COPY requirements.txt .
RUN --mount=type=bind,from=wheel-builder,source=/wheels,target=/wheels \
    python -m pip install --no-cache-dir --no-index --find-links=/wheels -r requirements.txt \
    && python -m pip check \
    && gallery-dl --version >/dev/null 2>&1

COPY --chown=app:app . .
COPY --chown=root:root docker-entrypoint.sh /usr/local/bin/utd-entrypoint.sh
RUN chmod 0755 /usr/local/bin/utd-entrypoint.sh

# Stage mounted root-owned cookies, then immediately drop privileges to app.
ENTRYPOINT ["/usr/local/bin/utd-entrypoint.sh"]

CMD ["python", "bot.py"]
