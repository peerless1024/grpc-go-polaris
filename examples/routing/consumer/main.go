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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	_ "github.com/polarismesh/grpc-go-polaris"
	grpcpolaris "github.com/polarismesh/grpc-go-polaris"
	"github.com/polarismesh/grpc-go-polaris/examples/common/pb"
)

var (
	calleeNamespace string
	calleeService   string
)

func initArgs() {
	flag.StringVar(&calleeNamespace, "calleeNamespace", "default", "被调用服务的命名空间")
	flag.StringVar(&calleeService, "calleeService", "RouteEchoServerGRPC", "被调用服务的名称")
}

const (
	listenPort   = 18081
	defaultCount = 20
)

func main() {
	// 设置日志格式
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Printf("[STARTUP] 开始初始化路由消费者服务...")

	initArgs()
	flag.Parse()

	// 参数验证
	if len(calleeNamespace) == 0 || len(calleeService) == 0 {
		log.Fatalf("[ERROR] calleeNamespace 和 calleeService 参数是必需的")
	}

	log.Printf("[STARTUP] 服务配置 - 命名空间: %s, 服务名: %s", calleeNamespace, calleeService)

	// 创建上下文
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 建立gRPC连接
	log.Printf("[STARTUP] 正在连接到Polaris服务: polaris://%s", calleeService)
	startTime := time.Now()
	conn, err := grpcpolaris.DialContext(ctx,
		fmt.Sprintf("polaris://%s", calleeService),
		grpcpolaris.WithClientNamespace(calleeNamespace),
		grpcpolaris.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		grpcpolaris.WithEnableRouter(),
	)
	if err != nil {
		log.Fatalf("[ERROR] 连接Polaris服务失败: %v", err)
	}
	defer func() {
		log.Printf("[SHUTDOWN] 正在关闭gRPC连接...")
		conn.Close()
	}()

	connectDuration := time.Since(startTime)
	log.Printf("[STARTUP] gRPC连接建立成功，耗时: %v", connectDuration)

	// 创建HTTP监听器
	address := fmt.Sprintf("0.0.0.0:%d", listenPort)
	log.Printf("[STARTUP] 正在创建HTTP监听器，地址: %s", address)
	listen, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("[ERROR] 创建监听器失败 %s: %v", address, err)
	}
	defer listen.Close()

	listenAddr := listen.Addr().String()
	log.Printf("[STARTUP] HTTP服务器监听地址: %s", listenAddr)

	// 创建gRPC客户端和HTTP处理器
	echoClient := pb.NewEchoServerClient(conn)
	echoHandler := &EchoHandler{
		echoClient: echoClient,
		ctx:        ctx,
	}

	log.Printf("[STARTUP] 创建Echo客户端和HTTP处理器成功")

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
		log.Printf("[STARTUP] 路由消费者服务启动成功！HTTP服务器正在运行...")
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

// EchoHandler is a http.Handler that implements the echo service.
type EchoHandler struct {
	echoClient pb.EchoServerClient

	ctx context.Context
}

func (s *EchoHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	clientAddr := getClientIP(r)
	requestID := fmt.Sprintf("%d", time.Now().UnixNano())

	log.Printf("[REQUEST] [%s] 收到HTTP请求 - 客户端: %s, 方法: %s, 路径: %s",
		requestID, clientAddr, r.Method, r.URL.Path)
	// 确保在函数结束时记录完成日志
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[ERROR] [%s] 请求处理发生panic: %v", requestID, r)
		}
	}()

	// 解析请求表单
	err := r.ParseForm()
	if err != nil {
		log.Printf("[ERROR] [%s] 解析请求表单失败: %v", requestID, err)
		http.Error(w, fmt.Sprintf("解析请求表单失败: %v", err), http.StatusBadRequest)
		return
	}

	// 解析value参数
	values := r.Form["value"]
	log.Printf("[REQUEST] [%s] 接收到value参数: %v", requestID, values)
	var value string
	if len(values) > 0 {
		value = values[0]
	} else {
		value = "default-message"
		log.Printf("[REQUEST] [%s] 未提供value参数，使用默认值: %s", requestID, value)
	}

	// 解析count参数
	counts := r.Form["count"]
	log.Printf("[REQUEST] [%s] 接收到count参数: %v", requestID, counts)
	count := defaultCount
	if len(counts) > 0 {
		v, err := strconv.Atoi(counts[0])
		if err != nil {
			log.Printf("[ERROR] [%s] 解析count参数 '%s' 失败: %v，使用默认值: %d",
				requestID, counts[0], err, defaultCount)
		} else if v > 0 && v <= 100 { // 限制最大请求次数
			count = v
		} else if v > 100 {
			count = 100
			log.Printf("[REQUEST] [%s] count参数 %d 超过最大限制，调整为: %d", requestID, v, count)
		}
	}

	log.Printf("[REQUEST] [%s] 最终参数 - value: '%s', count: %d", requestID, value, count)

	// 处理请求头中的元数据
	var md metadata.MD
	uid := r.Header.Get("uid")
	if len(uid) > 0 {
		md = metadata.Pairs("uid", uid)
		log.Printf("[REQUEST] [%s] 检测到用户ID: %s", requestID, uid)
	}

	// 添加其他可能的路由标签
	if userType := r.Header.Get("user-type"); userType != "" {
		if md == nil {
			md = metadata.Pairs("user-type", userType)
		} else {
			md = metadata.Join(md, metadata.Pairs("user-type", userType))
		}
		log.Printf("[REQUEST] [%s] 检测到用户类型: %s", requestID, userType)
	}

	if region := r.Header.Get("region"); region != "" {
		if md == nil {
			md = metadata.Pairs("region", region)
		} else {
			md = metadata.Join(md, metadata.Pairs("region", region))
		}
		log.Printf("[REQUEST] [%s] 检测到地区: %s", requestID, region)
	}

	ctx := metadata.NewOutgoingContext(context.Background(), md)

	// 执行gRPC调用
	log.Printf("[GRPC] [%s] 开始执行 %d 次gRPC调用...", requestID, count)
	builder := strings.Builder{}
	successCount := 0
	errorCount := 0
	totalCallDuration := time.Duration(0)

	for i := 0; i < count; i++ {
		callStart := time.Now()
		resp, err := s.echoClient.Echo(ctx, &pb.EchoRequest{Value: value})
		callDuration := time.Since(callStart)
		totalCallDuration += callDuration

		if err != nil {
			errorCount++
			log.Printf("[GRPC] [%s] 第 %d 次调用失败 - 消息: '%s', 错误: %v, 耗时: %v",
				requestID, i+1, value, err, callDuration)
			builder.WriteString(fmt.Sprintf("调用 %d 失败: %v\n", i+1, err))
		} else {
			successCount++
			responseValue := resp.GetValue()
			log.Printf("[GRPC] [%s] 第 %d 次调用成功 - 消息: '%s', 响应: '%s', 耗时: %v",
				requestID, i+1, value, responseValue, callDuration)
			builder.WriteString(fmt.Sprintf("%s\n", responseValue))
		}
	}

	// 记录gRPC调用统计
	avgCallDuration := totalCallDuration / time.Duration(count)
	log.Printf("[GRPC] [%s] gRPC调用统计 - 总次数: %d, 成功: %d, 失败: %d, 总耗时: %v, 平均耗时: %v",
		requestID, count, successCount, errorCount, totalCallDuration, avgCallDuration)

	totalDuration := time.Since(startTime)
	responseBody := builder.String()
	statusCode := getStatusCode(errorCount, successCount)

	log.Printf("[RESPONSE] [%s] 请求处理完成 - 成功: %d, 失败: %d, 总耗时: %v",
		requestID, successCount, errorCount, totalDuration)

	// 设置响应头
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Request-ID", requestID)
	w.Header().Set("X-Success-Count", strconv.Itoa(successCount))
	w.Header().Set("X-Error-Count", strconv.Itoa(errorCount))
	w.Header().Set("X-Total-Duration", totalDuration.String())

	// 设置状态码
	w.WriteHeader(statusCode)

	// 写入响应体
	bytesWritten, writeErr := w.Write([]byte(responseBody))
	if writeErr != nil {
		log.Printf("[ERROR] [%s] 写入响应失败: %v", requestID, writeErr)
		return
	}

	log.Printf("[RESPONSE] [%s] 响应发送完成 - 状态码: %d, 响应长度: %d字节, 实际写入: %d字节",
		requestID, statusCode, len(responseBody), bytesWritten)
}

// getClientIP 获取客户端真实IP地址
func getClientIP(r *http.Request) string {
	// 检查X-Forwarded-For头
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		ips := strings.Split(xff, ",")
		if len(ips) > 0 {
			return strings.TrimSpace(ips[0])
		}
	}

	// 检查X-Real-IP头
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return xri
	}

	// 使用RemoteAddr
	if ip, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return ip
	}

	return r.RemoteAddr
}

// getStatusCode 根据成功和失败次数确定HTTP状态码
func getStatusCode(errorCount, successCount int) int {
	if errorCount == 0 {
		return http.StatusOK
	} else if successCount > 0 {
		return http.StatusPartialContent
	} else {
		return http.StatusServiceUnavailable
	}
}
