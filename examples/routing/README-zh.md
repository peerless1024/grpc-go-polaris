# gRPC-Go-Polaris 动态路由入门

[English](./README.md) | 简体中文

提供基于gRPC框架开发的应用示例（包含consumer和provider两个应用），演示使用 gRPC 框架开发的应用如何接入北极星的动态路由。

## 目录介绍

- provider: gRPC 服务端示例，演示服务实例注册、反注册、以及心跳上报保活的功能。
- consumer: gRPC 客户端示例，演示服务发现、负载均衡、动态路由、以及服务调用的功能。

## 使用说明

### 修改配置

在 ```provider``` 以及 ```consumer``` 两个项目中，修改```polaris.yaml```，修改后配置如下所示。
其中，```${ip}```和```${port}```为Polaris后端服务的IP地址与端口号。

```yaml
global:
  serverConnector:
    addresses:
      - ${ip}:${port}
```

## 启动样例

### 启动Provider

- go mod 编译打包：

```shell
cd provider
make build
```
- 打开三个终端,启动3个provider

终端1
```shell
./bin --port="20000" --labels="env=dev"
```
终端2
```shell
./bin --port="20001" --labels="env=pre"
```
终端3
```shell
./bin --port="20002" --labels="env=prod"
```

### 启动Consumer

```shell
cd consumer
make run
```


### 验证

#### 控制台验证

登录polaris控制台，可以看到 RouteEchoServerGRPC 服务下存在对应的 provider 实例。

- 创建路由规则
请求头 uid=user123,路由到实例标签为env=dev的实例上

#### HTTP调用

执行http调用，其中`${app.port}`替换为consumer的监听端口（默认为18081）。

- 命中规则的请求
```shell
❯ curl -H "uid:user123" "http://127.0.0.1:18081?value=test&count=3"

echo: test, from env=dev (port: 20000)
echo: test, from env=dev (port: 20000)
echo: test, from env=dev (port: 20000)
```

- 未命中规则的请求:
```shell
❯ curl "http://127.0.0.1:18081?value=hello&count=5"                    
echo: hello, from env=prod (port: 20002)
echo: hello, from env=prod (port: 20002)
echo: hello, from env=pre (port: 20001)
echo: hello, from env=dev (port: 20000)
echo: hello, from env=dev (port: 20000)
```