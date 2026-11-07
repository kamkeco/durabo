# The Ripresa CLI as a container image: the single executable scripts/build-cli.sh makes, alone on
# a distroless base (glibc and the C++ runtime the executable links, no shell, no package manager,
# no Node: the executable is Node). Build it from the repository root, which holds the SDK, the
# engine's SQL and the migration bundle the CLI carries:
#
#   docker build -f cli/Dockerfile -t ripresa-cli .
#   docker run --rm -e RIPRESA_URL=postgresql://user:password@host:5432/db ripresa-cli doctor
#
# The image is for the platform it's built on (or --platform's). It runs as distroless's
# unprivileged user, the executable as PID 1: it handles SIGINT and SIGTERM itself (exit 130 or
# 143, its sessions stopped first) and starts no child processes, so it needs no init.
# Both bases are pinned by digest, and the executable is the same bytes from one build to the
# next, so two builds of one commit (with SOURCE_DATE_EPOCH and rewrite-timestamp, as the release
# dry run builds it) have the same digest. cli/Dockerfile.dockerignore keeps the build context to
# the files below.

FROM node:24-bookworm-slim@sha256:01d566e8d94d8c619591d78652babfccd3c6992a3dffa9ed5ab39e11cf6c70e9 AS build
WORKDIR /src
COPY sdk/typescript/package.json sdk/typescript/package-lock.json sdk/typescript/
RUN cd sdk/typescript && npm ci --no-audit --no-fund
COPY cli/package.json cli/package-lock.json cli/
RUN cd cli && npm ci --no-audit --no-fund
COPY sdk/typescript/tsconfig.json sdk/typescript/
COPY sdk/typescript/src sdk/typescript/src
COPY sql/ripresa sql/ripresa
COPY sql/migrations sql/migrations
COPY cli/tsconfig.json cli/build.mjs cli/
COPY cli/src cli/src
COPY scripts/build-cli.sh scripts/
RUN scripts/build-cli.sh --smoke

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
LABEL org.opencontainers.image.title="ripresa-cli" \
      org.opencontainers.image.description="The Ripresa command line" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /src/cli/dist/ripresa /usr/local/bin/ripresa
ENTRYPOINT ["/usr/local/bin/ripresa"]
CMD ["help"]
