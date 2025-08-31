# syntax=docker/dockerfile:1.7
FROM golang:1.22 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags "-s -w -buildid=" -buildvcs=false -o /out/report-user

# ---- runtime ----
FROM gcr.io/distroless/base-debian12
WORKDIR /app
COPY --from=build /out/report-user /app/report-user
USER nonroot:nonroot
EXPOSE 8003
ENTRYPOINT ["/app/report-user"]
