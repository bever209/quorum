# Build both binaries in a full Go image, ship them in a small static one.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/quorumd ./cmd/quorumctl

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/quorumd /out/quorumctl /usr/local/bin/
EXPOSE 7000 8000
VOLUME /data
ENTRYPOINT ["/usr/local/bin/quorumd"]
