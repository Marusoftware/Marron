FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/marron ./cmd/marron

FROM alpine:3.22
RUN apk add --no-cache ca-certificates
COPY --from=build /out/marron /usr/local/bin/marron
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/marron"]
