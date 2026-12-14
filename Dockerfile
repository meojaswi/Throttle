FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /throttle ./cmd/server

FROM scratch
COPY --from=build /throttle /throttle
EXPOSE 8080
ENTRYPOINT ["/throttle"]
