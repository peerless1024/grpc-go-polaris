/**
 * Tencent is pleased to support the open source community by making CL5 available.
 *
 * Copyright (C) 2019 THL A29 Limited, a Tencent company. All rights reserved.
 *
 * Licensed under the BSD 3-Clause License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://opensource.org/licenses/BSD-3-Clause
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/polarismesh/polaris-go"
	"google.golang.org/grpc/peer"

	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	listenPort int
	namespace  string
	service    string
)

func initArgs() {
	flag.IntVar(&listenPort, "port", 0, "listen port (0 for random port)")
	flag.StringVar(&namespace, "namespace", "default", "service namespace")
	flag.StringVar(&service, "service", "RateLimitEchoServerGRPC", "service name")
}

// EchoRateLimitService gRPC echo service struct
type EchoRateLimitService struct {
	address    string
	actualPort int
}

// Echo gRPC testing method
func (h *EchoRateLimitService) Echo(ctx context.Context, req *pb.EchoRequest) (*pb.EchoResponse, error) {
	startTime := time.Now()

	// 获取客户端IP地址
	clientIP := "unknown"
	if p, ok := peer.FromContext(ctx); ok {
		clientIP = p.Addr.String()
	}

	log.Printf("[REQUEST] 收到请求: %s, 客户端IP: %s", req.Value, clientIP)

	response := &pb.EchoResponse{Value: fmt.Sprintf("echo: %s, from client: %s, my addr is %s:%v", req.Value, clientIP,
		h.address, h.actualPort)}

	duration := time.Since(startTime)
	log.Printf("[RESPONSE] 处理完成，耗时: %v, 响应: %s", duration, response.Value)

	return response, nil
}

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("[STARTUP] 启动限流服务提供者...")

	initArgs()
	flag.Parse()

	// 打印配置信息
	log.Printf("[CONFIG] 服务配置 - 端口: %d, 命名空间: %s, 服务名: %s", listenPort, namespace, service)

	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("[NETWORK] 尝试监听地址: %s", address)

	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("[ERROR] 监听地址失败 %s: %v", address, err)
	}

	// 获取实际监听的端口
	actualAddr := listen.Addr().(*net.TCPAddr)
	log.Printf("[NETWORK] 成功监听地址: %s, 实际端口: %d", address, actualAddr.Port)

	sdkCtx, err := polaris.NewSDKContext()
	if nil != err {
		log.Fatalf("[ERROR] Failed to create SDK context, err is %v", err)
	}
	log.Printf("[STARTUP] Successfully created Polaris SDK context")
	defer sdkCtx.Destroy()

	host, err := getLocalHost(sdkCtx.GetConfig().GetGlobal().GetServerConnector().GetAddresses()[0])
	if err != nil {
		log.Fatalf("[ERROR] Failed to get local host, err is %v", err)
	}
	log.Printf("[STARTUP] Successfully determined local host: %s", host)

	log.Println("[POLARIS] 初始化 Polaris 服务器...")
	srv, err := grpcpolaris.NewServer(grpcpolaris.WithServiceName(service),
		grpcpolaris.WithServerNamespace(namespace),
		grpcpolaris.WithServerHost(host),
		// 开启限流能力
		grpcpolaris.WithPolarisRateLimit(),
	)
	if err != nil {
		log.Fatalf("[ERROR] 创建 Polaris 服务器失败: %v", err)
	}
	log.Println("[POLARIS] Polaris 服务器初始化成功，限流功能已启用")

	// 注册服务
	log.Println("[SERVICE] 注册 EchoServer 服务...")
	pb.RegisterEchoServerServer(srv.Server, &EchoRateLimitService{
		address:    host,
		actualPort: actualAddr.Port,
	})
	log.Println("[SERVICE] 服务注册完成")

	// 设置优雅关闭
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		sig := <-sigChan
		log.Printf("[SHUTDOWN] 收到信号 %v, 开始优雅关闭...", sig)
		srv.GracefulStop()
		log.Println("[SHUTDOWN] 服务已优雅关闭")
		os.Exit(0)
	}()

	// 启动服务
	log.Printf("[SERVER] 服务启动成功，监听端口: %d", actualAddr.Port)
	log.Println("[SERVER] 服务已就绪，等待客户端连接...")

	if err := srv.Serve(listen); err != nil {
		log.Printf("[ERROR] 服务运行错误: %v", err)
	}
}

func getLocalHost(serverAddr string) (string, error) {
	log.Printf("[STARTUP] Determining local host by connecting to Polaris server: %s", serverAddr)
	conn, err := net.Dial("tcp", serverAddr)
	if err != nil {
		return "", err
	}
	localAddr := conn.LocalAddr().String()
	colonIdx := strings.LastIndex(localAddr, ":")
	if colonIdx > 0 {
		return localAddr[:colonIdx], nil
	}
	return localAddr, nil
}
