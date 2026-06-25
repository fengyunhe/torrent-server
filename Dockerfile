FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod main.go ./
RUN go build -o torrent-server .

FROM alpine:latest
RUN apk --no-cache add aria2 ca-certificates
WORKDIR /root/
COPY --from=builder /app/torrent-server .
EXPOSE 18080
CMD ["./torrent-server"]
