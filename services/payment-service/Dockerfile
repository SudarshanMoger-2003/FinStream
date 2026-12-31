FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN go build -o /out/payment-api ./cmd/api

FROM alpine:3.20
COPY --from=build /out/payment-api /usr/local/bin/payment-api
ENTRYPOINT ["payment-api"]
