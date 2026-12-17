FROM golang:1.26-alpine AS builder
WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
ARG VERSION=dev
ENV GOPROXY=${GOPROXY}
COPY go.mod go.sum ./
RUN go mod download
COPY . ./
RUN apk add --no-cache make && CGO_ENABLED=0 GOOS=linux make VERSION=${VERSION}

FROM alpine:latest
WORKDIR /bin/
COPY --from=builder /src/image-syncer ./
RUN chmod +x ./image-syncer \
  && apk add -U --no-cache ca-certificates \
  && rm -rf /var/cache/apk/* \
  && mkdir -p /etc/ssl/certs \
  && update-ca-certificates --fresh
ENTRYPOINT ["image-syncer"]
CMD ["--config", "/etc/image-syncer/image-syncer.json"]
