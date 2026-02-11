#build stage
FROM golang:1.24-alpine AS builder
ARG WORKER_PATH
WORKDIR /go/src/app
COPY . .
RUN go build -o /go/bin/main ./cmd/${WORKER_PATH}/main.go

#final stage
FROM alpine:3.21.2
RUN apk --no-cache add ca-certificates
COPY --from=builder /go/bin/main /main
ENTRYPOINT ["/main"]
EXPOSE 30000