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
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/polarismesh/polaris-go/api"
	"github.com/polarismesh/polaris-go/pkg/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	_ "github.com/polarismesh/grpc-go-polaris"
	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	calleeNamespace string
	calleeService   string
)

func initArgs() {
	log.Println("[INFO] 初始化命令行参数...")
	flag.StringVar(&calleeNamespace, "calleeNamespace", "default", "被调用服务的命名空间")
	flag.StringVar(&calleeService, "calleeService", "CircuitBreakerEchoServerGRPC", "被调用服务的名称")
	log.Println("[INFO] 命令行参数初始化完成")
}

const (
	listenPort   = 18090
	defaultCount = 20
)

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("=== 熔断器消费者服务启动 ===")

	initArgs()
	flag.Parse()
	log.Printf("[INFO] 解析命令行参数完成 - calleeNamespace: %s, calleeService: %s", calleeNamespace, calleeService)

	// 参数验证
	if len(calleeNamespace) == 0 || len(calleeService) == 0 {
		log.Fatalf("[ERROR] calleeNamespace 和 calleeService 参数是必需的")
	}

	log.Println("[INFO] 初始化北极星熔断器功能...")
	initFunc()
	log.Println("[INFO] 北极星熔断器功能初始化完成")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	log.Printf("[INFO] 开始连接北极星服务 - 目标服务: polaris://%s, 命名空间: %s", calleeService, calleeNamespace)
	startTime := time.Now()
	conn, err := grpcpolaris.DialContext(ctx, fmt.Sprintf("polaris://%s", calleeService),
		grpcpolaris.WithClientNamespace(calleeNamespace),
		grpcpolaris.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		grpcpolaris.WithEnableCircuitBreaker(),
	)
	if err != nil {
		log.Fatalf("[ERROR] 连接北极星服务失败: %v", err)
	}
	defer func() {
		log.Println("[INFO] 关闭gRPC连接...")
		conn.Close()
	}()
	connectDuration := time.Since(startTime)
	log.Printf("[STARTUP] gRPC连接建立成功，耗时: %v", connectDuration)

	// 创建HTTP监听器
	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("[INFO] 准备监听HTTP地址: %s", address)
	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("[ERROR] 监听地址失败 %s: %v", address, err)
	}
	listenAddr := listen.Addr().String()
	log.Printf("[INFO] 成功监听HTTP地址: %s", listenAddr)

	log.Println("[INFO] 创建Echo客户端和HTTP处理器...")
	echoClient := pb.NewEchoServerClient(conn)
	echoHandler := &EchoHandler{
		echoClient: echoClient,
		ctx:        ctx,
	}
	log.Println("[INFO] HTTP服务器启动完成，等待请求...")

	// 创建HTTP服务器
	server := &http.Server{
		Handler:      echoHandler,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// 设置优雅关闭
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 启动HTTP服务器
	go func() {
		log.Printf("[STARTUP] 消费者服务启动成功！HTTP服务器正在运行...")
		log.Printf("[STARTUP] 可以通过以下方式测试:")
		log.Printf("[STARTUP]   curl \"http://%s?value=hello&count=5\"", listenAddr)
		log.Printf("[STARTUP]   curl -H \"uid: user123\" \"http://%s?value=test&count=3\"", listenAddr)

		if err := server.Serve(listen); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[ERROR] HTTP服务器启动失败: %v", err)
		}
	}()

	// 等待关闭信号
	sig := <-sigChan
	log.Printf("[SHUTDOWN] 收到信号 %v，开始优雅关闭...", sig)

	// 取消context
	cancel()

	// 创建关闭超时context
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// 优雅关闭HTTP服务器
	log.Printf("[SHUTDOWN] 正在关闭HTTP服务器...")
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("[ERROR] HTTP服务器关闭失败: %v", err)
		// 强制关闭
		if closeErr := server.Close(); closeErr != nil {
			log.Printf("[ERROR] 强制关闭HTTP服务器失败: %v", closeErr)
		}
	} else {
		log.Printf("[SHUTDOWN] HTTP服务器已优雅关闭")
	}

	log.Printf("[SHUTDOWN] 路由消费者服务已完全关闭")
}

func initFunc() {
	log.Println("[INFO] 设置北极星报告信息分析器...")
	grpcpolaris.SetReportInfoAnalyzer(func(info balancer.DoneInfo) (model.RetStatus, uint32) {
		recErr := info.Err
		if nil != recErr {
			st, _ := status.FromError(recErr)
			code := uint32(st.Code())
			log.Printf("[WARN] 请求失败 - 错误码: %d, 错误信息: %v", code, recErr)
			return api.RetFail, code
		}
		log.Printf("[DEBUG] 请求成功")
		return api.RetSuccess, 0
	})
	log.Println("[INFO] 北极星报告信息分析器设置完成")
}

// EchoHandler is a http.Handler that implements the echo service.
type EchoHandler struct {
	echoClient pb.EchoServerClient

	ctx context.Context
}

func (s *EchoHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	clientIP := r.RemoteAddr
	log.Printf("[INFO] 收到HTTP请求 - 方法: %s, 路径: %s, 客户端IP: %s", r.Method, r.URL.Path, clientIP)

	err := r.ParseForm()
	if nil != err {
		log.Printf("[ERROR] 解析请求表单失败: %v", err)
		w.WriteHeader(500)
		_, _ = w.Write([]byte(err.Error()))
		return
	}

	values := r.Form["value"]
	log.Printf("[INFO] 接收到value参数: %s", values)
	var value string
	if len(values) > 0 {
		value = values[0]
		log.Printf("[INFO] 使用value值: %s", value)
	} else {
		log.Println("[WARN] 未提供value参数，使用空字符串")
	}

	counts := r.Form["count"]
	log.Printf("[INFO] 接收到count参数: %s", counts)
	count := defaultCount
	if len(counts) > 0 {
		v, err := strconv.Atoi(counts[0])
		if nil != err {
			log.Printf("[WARN] 解析count值 %s 为整数失败: %s，使用默认值 %d", counts[0], err, defaultCount)
		} else if v > 0 {
			count = v
			log.Printf("[INFO] 使用count值: %d", count)
		} else {
			log.Printf("[WARN] count值 %d 无效，使用默认值 %d", v, defaultCount)
		}
	} else {
		log.Printf("[INFO] 未提供count参数，使用默认值: %d", defaultCount)
	}

	log.Printf("[INFO] 开始发送 %d 次Echo请求到服务端...", count)
	builder := strings.Builder{}
	successCount := 0
	failCount := 0

	for i := 0; i < count; i++ {
		reqStartTime := time.Now()
		resp, err := s.echoClient.Echo(s.ctx, &pb.EchoRequest{Value: value})
		reqDuration := time.Since(reqStartTime)

		if nil != err {
			failCount++
			log.Printf("[ERROR] 第 %d 次请求失败 - 消息: %s, 耗时: %v, 错误: %v", i+1, value, reqDuration, err)
			builder.Write([]byte(fmt.Sprintf("请求 %d 失败: %s\n", i+1, err.Error())))
			continue
		}

		successCount++
		log.Printf("[INFO] 第 %d 次请求成功 - 消息: %s, 响应: %s, 耗时: %v", i+1, value, resp.GetValue(), reqDuration)
		builder.Write([]byte(fmt.Sprintf("请求 %d 成功: %s\n", i+1, resp.GetValue())))
	}

	totalDuration := time.Since(startTime)
	log.Printf("[INFO] 请求批次完成 - 总请求数: %d, 成功: %d, 失败: %d, 总耗时: %v", count, successCount, failCount, totalDuration)

	w.WriteHeader(200)
	_, _ = w.Write([]byte(builder.String()))
	time.Sleep(100 * time.Millisecond)

	log.Printf("[INFO] HTTP请求处理完成 - 客户端IP: %s, 总耗时: %v", clientIP, time.Since(startTime))
}
