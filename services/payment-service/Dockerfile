FROM golang:1.25.5-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY shared ./shared
COPY services/payment-service ./services/payment-service

RUN CGO_ENABLED=0 GOOS=linux go build \
    -o /out/payment-api \
    ./services/payment-service/cmd/api

FROM alpine:3.21

RUN apk --no-cache add ca-certificates

COPY --from=build /out/payment-api /usr/local/bin/payment-api

EXPOSE 8082

ENTRYPOINT ["payment-api"]