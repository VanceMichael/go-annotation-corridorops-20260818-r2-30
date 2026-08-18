FROM --platform=$BUILDPLATFORM golang:1.22-bookworm AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH GOTOOLCHAIN=local go build -trimpath -o /out/corridorops ./cmd/server

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/corridorops /app/corridorops
EXPOSE 8080
ENV CORRIDOROPS_ADDR=:8080 CORRIDOROPS_DB=/data/corridorops.db
VOLUME ["/data"]
ENTRYPOINT ["/app/corridorops"]
