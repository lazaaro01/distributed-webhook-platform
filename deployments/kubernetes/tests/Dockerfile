FROM golang:1.25.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go test -c -race -tags=integration -o /integration.test ./tests/integration

FROM debian:trixie-slim
COPY --from=build /integration.test /integration.test
USER 10001:10001
ENTRYPOINT ["/integration.test"]
