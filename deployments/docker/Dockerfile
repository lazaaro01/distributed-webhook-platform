FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /api ./cmd/api && CGO_ENABLED=0 go build -trimpath -o /migrate ./cmd/migrate

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && addgroup -S webhook && adduser -S -G webhook webhook
COPY --from=build /api /usr/local/bin/api
COPY --from=build /migrate /usr/local/bin/migrate
USER webhook
EXPOSE 8080
ENTRYPOINT ["api"]
