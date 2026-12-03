# Build: static binary, no CGO.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/extractor ./cmd/extractor

# Run: distroless, non-root, ~15 MB, no shell.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/extractor /extractor
USER nonroot:nonroot
EXPOSE 9100
ENTRYPOINT ["/extractor"]
