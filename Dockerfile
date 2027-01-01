# SPDX-License-Identifier: AGPL-3.0-only
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /filester-web .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /filester-web /filester-web
COPY LICENSE third_party /licenses/
USER 65534
EXPOSE 8080
ENTRYPOINT ["/filester-web"]
