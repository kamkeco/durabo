# The Ripresa CLI as a container image. Build it from the repository root, which holds the SDK, the
# engine's SQL and the migration bundle the CLI carries:
#
#   docker build -f cli/Dockerfile -t ripresa-cli .
#   docker run --rm -e RIPRESA_URL=postgresql://user:password@host:5432/db ripresa-cli doctor
#
# The image runs dist/ripresa.cjs, the same bundle npm publishes, on Node 24, as an unprivileged
# user, with tini as PID 1 so Ctrl-C and docker stop reach it. cli/Dockerfile.dockerignore keeps
# the build context to the files below.

FROM node:24-alpine AS build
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
RUN cd cli && npm run build && node dist/ripresa.cjs version

FROM node:24-alpine
RUN apk add --no-cache tini
COPY --from=build /src/cli/dist/ripresa.cjs /usr/local/lib/ripresa/ripresa.cjs
USER node
ENTRYPOINT ["/sbin/tini", "--", "node", "/usr/local/lib/ripresa/ripresa.cjs"]
CMD ["help"]
