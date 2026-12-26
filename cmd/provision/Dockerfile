# Build from the repo root: docker build -f cmd/provision/Dockerfile .
FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/provision ./cmd/provision

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/provision /provision
USER nonroot:nonroot
ENTRYPOINT ["/provision"]
