# --- сборка ---
FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -ldflags="-s -w" -o /agent .

# --- рантайм: пустой образ, только бинарь и каталог ---
FROM scratch
COPY --from=builder /agent /agent
COPY catalog.json /etc/agent/catalog.json
ENV NATS_URL=nats://nats:4222
# Числовой UID работает и без /etc/passwd, которого в scratch нет.
USER 10001:10001
ENTRYPOINT ["/agent", "-catalog", "/etc/agent/catalog.json"]
