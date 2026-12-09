FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/anyam-connector-agent .

FROM alpine:3.21
RUN sed -i 's|https://|http://|g' /etc/apk/repositories \
    && apk add --no-cache ca-certificates
COPY --from=builder /out/anyam-connector-agent /usr/local/bin/anyam-connector-agent
ENTRYPOINT ["/usr/local/bin/anyam-connector-agent"]
