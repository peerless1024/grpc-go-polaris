# gRPC-Go-Polaris QuickStart example

English | [简体中文](./README-zh.md)

Provide consumer and provider applications which based on gRPC framework, to show how to make gRPC application access polaris rapidly.

## Content

- provider: gRPC server application, demo service register, deregister, heartbeat.
- consumer: gRPC client application, demo service discovery, and load balance.

## Instruction

### Configuration

Modify ```polaris.yaml``` in ```provider``` and ```consumer```, which is showed as below:
besides, ```${ip}``` and ```${port}``` is the address of polaris server.

```yaml
global:
  serverConnector:
    addresses:
    - ${ip}:${port}
```

## Start application

### Start Provider

```shell
cd provider
make run
```

### Start Consumer

```shell
cd consumer
make run
```

### Verify

#### Check polaris console

Login into polaris console, and check the instances in Service `EchoServerGRPC`.

#### Invoke by http call

Invoke http call，replace `${app.port}` to the consumer port (18080 by default).
```shell
curl -L -X GET 'http://localhost:${app.port}/echo?value=hello_world'
```

expect：`echo: hello_world`