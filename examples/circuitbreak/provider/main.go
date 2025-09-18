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
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	namespace    string
	service      string
	listenPort   int
	errorRate    int    // 错误率百分比 (0-100)
	errorPattern string // 错误模式: "rate" 或 "sequence"
	errorCount   int    // 连续错误次数（用于sequence模式）
)

func initArgs() {
	flag.StringVar(&namespace, "namespace", "default", "namespace")
	flag.StringVar(&service, "service", "CircuitBreakerEchoServerGRPC", "service")
	flag.IntVar(&listenPort, "port", 0, "listen port")
	flag.IntVar(&errorRate, "error-rate", 0, "error rate percentage (0-100)")
	flag.StringVar(&errorPattern, "error-pattern", "rate", "error pattern: 'rate' or 'sequence'")
	flag.IntVar(&errorCount, "error-count", 3, "consecutive error count for sequence pattern")

	log.Println("初始化命令行参数完成")
}

// EchoCircuitBreakerService gRPC echo service struct
type EchoCircuitBreakerService struct {
	address      string
	requestCount int64 // 请求计数器
}

// Echo gRPC testing method
func (h *EchoCircuitBreakerService) Echo(ctx context.Context, req *pb.EchoRequest) (*pb.EchoResponse, error) {
	startTime := time.Now()
	h.requestCount++

	log.Printf("收到Echo请求 - 客户端请求值: %s, 请求序号: %d", req.Value, h.requestCount)

	// 根据配置决定是否返回错误
	shouldReturnError := h.shouldReturnError()

	if shouldReturnError {
		duration := time.Since(startTime)
		log.Printf("返回错误响应 - 请求值: %s, 请求序号: %d, 处理耗时: %v", req.Value, h.requestCount, duration)
		msg := fmt.Sprintf("模拟服务器内部错误 (HTTP 500), from %s", h.address)
		return nil, status.Error(codes.Internal, msg)
	}

	response := &pb.EchoResponse{Value: fmt.Sprintf("echo: %s, from %s", req.Value, h.address)}

	duration := time.Since(startTime)
	log.Printf("返回成功响应 - 响应值: %s, 请求序号: %d, 处理耗时: %v", response.Value, h.requestCount, duration)

	return response, nil
}

// shouldReturnError 根据配置决定是否返回错误
func (h *EchoCircuitBreakerService) shouldReturnError() bool {
	if errorRate <= 0 {
		return false
	}

	switch strings.ToLower(errorPattern) {
	case "rate":
		// 基于错误率的随机错误
		return (h.requestCount % 100) < int64(errorRate)
	case "sequence":
		// 基于序列的错误模式：每N个请求中前M个返回错误
		cycleSize := int64(errorCount + (100 - errorRate))
		positionInCycle := h.requestCount % cycleSize
		return positionInCycle < int64(errorCount)
	default:
		// 默认使用rate模式
		return (h.requestCount % 100) < int64(errorRate)
	}
}

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("=== 熔断器提供者服务启动 ===")

	initArgs()
	flag.Parse()

	log.Printf("解析命令行参数完成 - namespace: %s, service: %s, port: %d", namespace, service, listenPort)
	log.Printf("错误配置 - 错误率: %d%%, 错误模式: %s, 连续错误次数: %d", errorRate, errorPattern, errorCount)

	if len(namespace) == 0 || len(service) == 0 {
		log.Fatal("错误: namespace 和 service 参数是必需的")
	}

	// 创建监听地址
	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("准备监听地址: %s", address)

	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("监听地址失败 %s: %v", address, err)
	}

	listenAddr := listen.Addr().String()
	log.Printf("成功监听地址: %s", listenAddr)

	// 创建gRPC服务器
	log.Println("创建gRPC服务器...")
	srv := grpc.NewServer()

	// 注册服务
	echoService := &EchoCircuitBreakerService{address: listenAddr}
	pb.RegisterEchoServerServer(srv, echoService)
	log.Printf("注册Echo服务完成 - 服务地址: %s", listenAddr)

	// 执行北极星的注册命令
	log.Printf("开始向北极星注册服务 - namespace: %s, service: %s", namespace, service)
	if err := grpcpolaris.Serve(srv, listen,
		grpcpolaris.WithServiceName(service),
		grpcpolaris.WithServerNamespace(namespace),
	); err != nil {
		log.Fatalf("服务启动失败: %v", err)
	}

	log.Println("=== 熔断器提供者服务已停止 ===")
}
