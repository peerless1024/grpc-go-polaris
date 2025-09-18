# gRPC-Go-Polaris Dynamic Routing Quick Start

English | [简体中文](./README-zh.md)

Provide consumer and provider applications based on gRPC framework, demonstrating how gRPC applications can integrate with Polaris dynamic routing.

## Directory Structure

- provider: gRPC server example, demonstrating service registration, deregistration, and heartbeat reporting.
- consumer: gRPC client example, demonstrating service discovery, load balancing, dynamic routing, and service invocation.

## Usage Instructions

### Configuration

Modify ```polaris.yaml``` in both ```provider``` and ```consumer``` projects. The configuration should be as follows:
Where ```${ip}``` and ```${port}``` are the IP address and port of the Polaris backend service.

```yaml
global:
  serverConnector:
    addresses:
      - ${ip}:${port}
```

## Start Examples

### Start Provider

- Compile and build with go mod:

```shell
cd provider
make build
```

- Open three terminals and start 3 providers

Terminal 1:
```shell
./bin --port="20000" --labels="env=dev"
```

Terminal 2:
```shell
./bin --port="20001" --labels="env=pre"
```

Terminal 3:
```shell
./bin --port="20002" --labels="env=prod"
```

### Start Consumer

```shell
cd consumer
make run
```

### Verification

#### Console Verification

Login to the Polaris console and check that the corresponding provider instances exist under the RouteEchoServerGRPC service.

- Create routing rules
Request header uid=user123, route to instances with label env=dev

#### HTTP Invocation

Execute HTTP calls, where `${app.port}` should be replaced with the consumer's listening port (default is 18081).

- Requests that match the rule:
```shell
❯ curl -H "uid:user123" "http://127.0.0.1:18081?value=test&count=3"

echo: test, from env=dev (port: 20000)
echo: test, from env=dev (port: 20000)
echo: test, from env=dev (port: 20000)
```

- Requests that don't match the rule:
```shell
❯ curl "http://127.0.0.1:18081?value=hello&count=5"                    
echo: hello, from env=prod (port: 20002)
echo: hello, from env=prod (port: 20002)
echo: hello, from env=pre (port: 20001)
echo: hello, from env=dev (port: 20000)
echo: hello, from env=dev (port: 20000)
```