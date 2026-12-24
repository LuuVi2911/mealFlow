# syntax=docker/dockerfile:1
FROM golang:1.27.5-alpine AS build
ARG SERVICE
WORKDIR /src
ENV GOWORK=off CGO_ENABLED=0
COPY contracts/ ./contracts/
COPY dbpool/ ./dbpool/
COPY ${SERVICE}/go.mod ${SERVICE}/go.sum ./${SERVICE}/
WORKDIR /src/${SERVICE}
RUN go mod download
COPY ${SERVICE}/ ./
RUN go build -trimpath -tags timetzdata -o /service ./cmd/${SERVICE}

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /service /service
USER 65532:65532
STOPSIGNAL SIGTERM
ENTRYPOINT ["/service"]
