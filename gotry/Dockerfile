FROM golang:1.25-alpine AS builder

RUN apk add --no-cache ca-certificates
COPY extra-ca.pem /usr/local/share/ca-certificates/extra-ca.crt
RUN update-ca-certificates

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY main.go extra-ca.pem ./
RUN CGO_ENABLED=0 go build -o /gotry .

FROM alpine:3.21
COPY --from=builder /gotry /gotry
EXPOSE 8080
ENTRYPOINT ["/gotry"]
