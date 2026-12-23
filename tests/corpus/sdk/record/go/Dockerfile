FROM golang:1.26-bookworm
WORKDIR /client
COPY main.go .
RUN go mod init client && go get github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus@v1.11.0 && go mod tidy && go build -o client .
CMD ["./client"]
