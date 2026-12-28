# Vör: one program; the first argument chooses the service, or `migrate`.
#   docker buildx build --platform linux/amd64,linux/arm64 --build-arg VERSION=0.1.0 .
# No shell and no system in the result. The program writes no file: run it with a read-only root file system.
# The program is built on the machine's own processor for the processor of the image.
FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS program
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=0.0.0
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w -X github.com/iRavenIO/odin/pkg/version.Release=${VERSION}" -o /vor ./cmd/vor

FROM scratch
LABEL org.opencontainers.image.licenses="Apache-2.0"
COPY --from=program /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=program /src/LICENSE /LICENSE
COPY --from=program /vor /vor
USER 65532:65532
EXPOSE 8080 8081
ENTRYPOINT ["/vor"]
