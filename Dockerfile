# The machine-runner worker image. It holds no credentials: AWS and Hatchet
# settings come from the environment at run time.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /machine-runner ./cmd/machine-runner

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 runner
USER runner
WORKDIR /home/runner
COPY --from=build /machine-runner /usr/local/bin/machine-runner
ENV MACHINE_RUNNER_STATE_DIR=/home/runner/.machine-runner
ENTRYPOINT ["machine-runner"]
CMD ["worker"]
