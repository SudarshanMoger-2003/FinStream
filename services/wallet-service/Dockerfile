FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN go build -o /out/wallet-api ./cmd/api

FROM alpine:3.20
COPY --from=build /out/wallet-api /usr/local/bin/wallet-api
ENTRYPOINT ["wallet-api"]
