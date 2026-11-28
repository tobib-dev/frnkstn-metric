FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /adapter .

FROM scratch
COPY --from=build /adapter /adapter
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/adapter"]
