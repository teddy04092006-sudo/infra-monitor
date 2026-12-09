# ---- build stage ----
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
# modernc.org/sqlite is pure Go, so no CGO / gcc is needed.
RUN go mod tidy && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/monitor ./cmd/monitor

# ---- runtime stage ----
FROM alpine:latest
RUN apk add --no-cache ca-certificates tzdata \
 && adduser -D -u 10001 app && mkdir /data && chown app /data
COPY --from=build /out/monitor /usr/local/bin/monitor
USER app
ENV ADDR=:8080 DB_PATH=/data/monitor.db
EXPOSE 8080
VOLUME /data
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["monitor"]
