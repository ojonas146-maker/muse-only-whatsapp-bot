FROM golang:1.24-bookworm AS build
ENV GOTOOLCHAIN=auto CGO_ENABLED=1
WORKDIR /src
COPY . .
RUN go mod tidy && go build -o /muse-only .
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /muse-only /usr/local/bin/muse-only
CMD ["muse-only"]
