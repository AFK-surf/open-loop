# The image Railway runs for https://loop.afk.surf: the single-file `open-loop` that
# .github/workflows/deploy.yml builds on ubuntu-latest (Ubuntu 26.04), on the same Ubuntu (glibc 2.43).
# ca-certificates: OTP :ssl verify_peer to GitHub REST API and Monoid MCP needs the system roots.
FROM ubuntu:26.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY open-loop /usr/local/bin/open-loop
RUN chmod +x /usr/local/bin/open-loop
ENV OPEN_LOOP_BIND=0.0.0.0
ENV OPEN_LOOP_DATA_DIR=/data
EXPOSE 8080
CMD ["/bin/sh", "-c", "export OPEN_LOOP_PORT=${OPEN_LOOP_PORT:-${PORT:-8080}}; exec /usr/local/bin/open-loop serve"]
