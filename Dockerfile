FROM golang:1.21-alpine AS builder
WORKDIR /build
COPY go.mod .
RUN go mod download
COPY . .
RUN go build -o csi-driver .

FROM alpine:latest
RUN apk add --no-cache util-linux e2fsprogs
WORKDIR /
COPY --from=builder /build/csi-driver .
ENTRYPOINT ["/csi-driver"]
