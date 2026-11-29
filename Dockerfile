# syntax=docker/dockerfile:1.7
# Multi-arch image: linux/amd64, linux/arm64 (build with buildx).

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ) && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
      -ldflags="-s -w \
        -X github.com/Montelibero/MTLHistory/internal/version.Version=$VERSION \
        -X github.com/Montelibero/MTLHistory/internal/version.Commit=$COMMIT \
        -X github.com/Montelibero/MTLHistory/internal/version.Date=$DATE" \
      -o /out/mtlhistory ./cmd/mtlhistory

FROM alpine:3.22
ARG VERSION=dev
RUN apk add --no-cache git ca-certificates tzdata && \
    adduser -D -u 10001 -h /var/lib/mtlhistory mtlhistory && \
    mkdir -p /var/lib/mtlhistory/checkout /etc/mtlhistory && \
    chown -R mtlhistory:mtlhistory /var/lib/mtlhistory
COPY --from=build /out/mtlhistory /usr/local/bin/mtlhistory
COPY config.json /etc/mtlhistory/config.example.json
USER mtlhistory
ENV MTLHISTORY_VERSION=$VERSION \
    CONFIG_PATH=/etc/mtlhistory/config.json \
    DATA_DIR=/var/lib/mtlhistory/checkout/data \
    GIT_CHECKOUT_DIR=/var/lib/mtlhistory/checkout \
    RUN_AT_UTC=00:07
# The checkout lives on a volume whose owner may differ from the image user.
RUN git config --global --add safe.directory '*'
ENTRYPOINT ["/usr/local/bin/mtlhistory"]
CMD ["daemon"]
