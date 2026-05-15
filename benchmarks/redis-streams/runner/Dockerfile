FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod .
COPY main.go .
RUN go build -trimpath -ldflags="-s -w" -o /usr/local/bin/redis-streams-bench .

FROM alpine:3.20
COPY --from=build /usr/local/bin/redis-streams-bench /usr/local/bin/redis-streams-bench
ENTRYPOINT ["redis-streams-bench"]
