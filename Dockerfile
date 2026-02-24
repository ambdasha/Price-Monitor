FROM golang:1.25.5-alpine AS builder

RUN apk add --no-cache git

WORKDIR /app


COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG SERVICE_NAME
RUN echo "Building service: ${SERVICE_NAME}" && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/main ./cmd/${SERVICE_NAME}/main.go

FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

COPY --from=builder /app/main .


COPY --from=builder /app/migrations ./migrations

CMD ["./main"]