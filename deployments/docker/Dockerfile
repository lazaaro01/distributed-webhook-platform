FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /api ./cmd/api && CGO_ENABLED=0 go build -trimpath -o /migrate ./cmd/migrate && CGO_ENABLED=0 go build -trimpath -o /outbox-publisher ./cmd/outbox-publisher && CGO_ENABLED=0 go build -trimpath -o /worker ./cmd/worker

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && addgroup -S -g 10001 webhook && adduser -S -u 10001 -G webhook webhook
COPY --from=build /api /usr/local/bin/api
COPY --from=build /migrate /usr/local/bin/migrate
COPY --from=build /outbox-publisher /usr/local/bin/outbox-publisher
COPY --from=build /worker /usr/local/bin/worker
USER 10001:10001
EXPOSE 8080 8081 8082
ENTRYPOINT ["api"]
