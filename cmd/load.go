package cmd

import (
        "context"
        "encoding/json"
        "fmt"
        "html/template"
        "io"
        "net/http"
        "os"
        "runtime"
        "sync"
        "sync/atomic"
        "time"

        "github.com/spf13/cobra"
        "gopkg.in/yaml.v2"
)

// TestConfig represents the configuration for a performance test
type TestConfig struct {
        URL         string            `yaml:"url"`
        Method      string            `yaml:"method"`
        Headers     map[string]string `yaml:"headers"`
        Body        string            `yaml:"body"`
        Concurrency int               `yaml:"concurrency"`
        Duration    time.Duration     `yaml:"duration"`
        Timeout     time.Duration     `yaml:"timeout"`
}

// TestResult holds the results of a performance test
type TestResult struct {
        TotalRequests     int64         `json:"total_requests"`
        SuccessRequests   int64         `json:"success_requests"`
        FailedRequests    int64         `json:"failed_requests"`
        AverageResponse   time.Duration `json:"average_response_time"`
        MinResponse       time.Duration `json:"min_response_time"`
        MaxResponse       time.Duration `json:"max_response_time"`
        RequestsPerSecond float64       `json:"requests_per_second"`
        TestDuration      time.Duration `json:"test_duration"`
        Timestamp         time.Time     `json:"timestamp"`
        MemoryUsage       MemoryStats   `json:"memory_usage"`
        CPUUsage          CPUStats      `json:"cpu_usage"`
}

type MemoryStats struct {
        Alloc      uint64 `json:"alloc_bytes"`
        TotalAlloc uint64 `json:"total_alloc_bytes"`
        Sys        uint64 `json:"sys_bytes"`
        NumGC      uint32 `json:"num_gc"`
}

type CPUStats struct {
        NumGoroutine int    `json:"num_goroutine"`
        NumCPU       int    `json:"num_cpu"`
        GOMAXPROCS   int    `json:"gomaxprocs"`
}

var (
        url         string
        method      string
        concurrency int
        duration    string
        timeout     string
        configFile  string
        outputFile  string
        htmlOutput  string
)

var LoadCmd = &cobra.Command{
        Use:   "load",
        Short: "HTTP負荷テストを実行",
        Long:  `指定されたURLに対してHTTP負荷テストを実行し、詳細なパフォーマンス指標を収集します。`,
        Run:   runLoadTest,
}

func init() {
        LoadCmd.Flags().StringVarP(&url, "url", "u", "", "テスト対象のURL")
        LoadCmd.Flags().StringVarP(&method, "method", "m", "GET", "HTTPメソッド")
        LoadCmd.Flags().IntVarP(&concurrency, "concurrency", "c", 10, "同時接続数")
        LoadCmd.Flags().StringVarP(&duration, "duration", "d", "30s", "テスト実行時間")
        LoadCmd.Flags().StringVarP(&timeout, "timeout", "t", "30s", "リクエストタイムアウト")
        LoadCmd.Flags().StringVarP(&configFile, "config", "f", "", "設定ファイルのパス")
        LoadCmd.Flags().StringVarP(&outputFile, "output", "o", "", "結果をJSONファイルに保存")
        LoadCmd.Flags().StringVarP(&htmlOutput, "html", "", "", "結果をHTMLレポートとして保存")
}

func runLoadTest(cmd *cobra.Command, args []string) {
        var config TestConfig
        
        // Load configuration from file if specified
        if configFile != "" {
                data, err := os.ReadFile(configFile)
                if err != nil {
                        fmt.Printf("設定ファイル読み込みエラー: %v\n", err)
                        return
                }
                
                if err := yaml.Unmarshal(data, &config); err != nil {
                        fmt.Printf("設定ファイル解析エラー: %v\n", err)
                        return
                }
        } else {
                // Use command line arguments
                config.URL = url
                config.Method = method
                config.Concurrency = concurrency
                
                var err error
                config.Duration, err = time.ParseDuration(duration)
                if err != nil {
                        fmt.Printf("期間解析エラー: %v\n", err)
                        return
                }
                
                config.Timeout, err = time.ParseDuration(timeout)
                if err != nil {
                        fmt.Printf("タイムアウト解析エラー: %v\n", err)
                        return
                }
        }
        
        // Validate that URL is provided either via config or command line
        if config.URL == "" {
                fmt.Printf("エラー: URLが指定されていません。--url フラグまたは設定ファイルでURLを指定してください。\n")
                return
        }
        
        fmt.Printf("負荷テスト開始...\n")
        fmt.Printf("URL: %s\n", config.URL)
        fmt.Printf("メソッド: %s\n", config.Method)
        fmt.Printf("同時接続数: %d\n", config.Concurrency)
        fmt.Printf("実行時間: %s\n", config.Duration)
        fmt.Printf("タイムアウト: %s\n", config.Timeout)
        fmt.Println("---")
        
        result := performLoadTest(config)
        printResults(result)
        
        // Save results if output file specified
        if outputFile != "" {
                saveJSONResults(result, outputFile)
        }
        
        // Generate HTML report if specified
        if htmlOutput != "" {
                generateHTMLReport(result, htmlOutput)
        }
}

func performLoadTest(config TestConfig) TestResult {
        ctx, cancel := context.WithTimeout(context.Background(), config.Duration)
        defer cancel()
        
        client := &http.Client{
                Timeout: config.Timeout,
        }
        
        var (
                totalRequests   int64
                successRequests int64
                failedRequests  int64
                totalDuration   int64
                minDuration     = int64(^uint64(0) >> 1)
                maxDuration     int64
                wg              sync.WaitGroup
                mu              sync.Mutex
        )
        
        startTime := time.Now()
        
        // Record initial memory stats
        var memBefore runtime.MemStats
        runtime.GC()
        runtime.ReadMemStats(&memBefore)
        
        // Start workers
        for i := 0; i < config.Concurrency; i++ {
                wg.Add(1)
                go func() {
                        defer wg.Done()
                        
                        for {
                                select {
                                case <-ctx.Done():
                                        return
                                default:
                                        duration := makeRequest(client, config)
                                        
                                        atomic.AddInt64(&totalRequests, 1)
                                        if duration > 0 {
                                                atomic.AddInt64(&successRequests, 1)
                                                atomic.AddInt64(&totalDuration, int64(duration))
                                                
                                                mu.Lock()
                                                if int64(duration) < minDuration {
                                                        minDuration = int64(duration)
                                                }
                                                if int64(duration) > maxDuration {
                                                        maxDuration = int64(duration)
                                                }
                                                mu.Unlock()
                                        } else {
                                                atomic.AddInt64(&failedRequests, 1)
                                        }
                                }
                        }
                }()
        }
        
        // Wait for test completion
        wg.Wait()
        endTime := time.Now()
        testDuration := endTime.Sub(startTime)
        
        // Record final memory stats
        var memAfter runtime.MemStats
        runtime.GC()
        runtime.ReadMemStats(&memAfter)
        
        // Calculate averages
        var avgDuration time.Duration
        if successRequests > 0 {
                avgDuration = time.Duration(totalDuration / successRequests)
        }
        
        rps := float64(totalRequests) / testDuration.Seconds()
        
        return TestResult{
                TotalRequests:     totalRequests,
                SuccessRequests:   successRequests,
                FailedRequests:    failedRequests,
                AverageResponse:   avgDuration,
                MinResponse:       time.Duration(minDuration),
                MaxResponse:       time.Duration(maxDuration),
                RequestsPerSecond: rps,
                TestDuration:      testDuration,
                Timestamp:         startTime,
                MemoryUsage: MemoryStats{
                        Alloc:      memAfter.Alloc,
                        TotalAlloc: memAfter.TotalAlloc,
                        Sys:        memAfter.Sys,
                        NumGC:      memAfter.NumGC - memBefore.NumGC,
                },
                CPUUsage: CPUStats{
                        NumGoroutine: runtime.NumGoroutine(),
                        NumCPU:       runtime.NumCPU(),
                        GOMAXPROCS:   runtime.GOMAXPROCS(0),
                },
        }
}

func makeRequest(client *http.Client, config TestConfig) time.Duration {
        start := time.Now()
        
        req, err := http.NewRequest(config.Method, config.URL, nil)
        if err != nil {
                return 0
        }
        
        // Add headers if specified
        for key, value := range config.Headers {
                req.Header.Set(key, value)
        }
        
        resp, err := client.Do(req)
        if err != nil {
                return 0
        }
        
        defer resp.Body.Close()
        
        // Read response body to completion
        io.Copy(io.Discard, resp.Body)
        
        if resp.StatusCode < 200 || resp.StatusCode >= 400 {
                return 0
        }
        
        return time.Since(start)
}

func printResults(result TestResult) {
        fmt.Printf("\n=== テスト結果 ===\n")
        fmt.Printf("総リクエスト数: %d\n", result.TotalRequests)
        fmt.Printf("成功リクエスト: %d\n", result.SuccessRequests)
        fmt.Printf("失敗リクエスト: %d\n", result.FailedRequests)
        fmt.Printf("平均応答時間: %s\n", result.AverageResponse)
        fmt.Printf("最小応答時間: %s\n", result.MinResponse)
        fmt.Printf("最大応答時間: %s\n", result.MaxResponse)
        fmt.Printf("1秒あたりリクエスト数: %.2f req/s\n", result.RequestsPerSecond)
        fmt.Printf("テスト実行時間: %s\n", result.TestDuration)
        fmt.Printf("\n=== リソース使用量 ===\n")
        fmt.Printf("メモリ使用量: %.2f MB\n", float64(result.MemoryUsage.Alloc)/1024/1024)
        fmt.Printf("総メモリ割り当て: %.2f MB\n", float64(result.MemoryUsage.TotalAlloc)/1024/1024)
        fmt.Printf("GC実行回数: %d\n", result.MemoryUsage.NumGC)
        fmt.Printf("Goroutine数: %d\n", result.CPUUsage.NumGoroutine)
        fmt.Printf("CPU数: %d\n", result.CPUUsage.NumCPU)
}

func saveJSONResults(result TestResult, filename string) {
        data, err := json.MarshalIndent(result, "", "  ")
        if err != nil {
                fmt.Printf("JSON出力エラー: %v\n", err)
                return
        }
        
        err = os.WriteFile(filename, data, 0644)
        if err != nil {
                fmt.Printf("ファイル保存エラー: %v\n", err)
                return
        }
        
        fmt.Printf("結果を %s に保存しました\n", filename)
}

func generateHTMLReport(result TestResult, filename string) {
        tmpl := `
<!DOCTYPE html>
<html lang="ja">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>パフォーマンステスト結果</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; background-color: #f5f5f5; }
        .container { max-width: 800px; margin: 0 auto; background-color: white; padding: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
        h1, h2 { color: #333; }
        .metric { display: inline-block; margin: 10px; padding: 15px; background-color: #f8f9fa; border-radius: 5px; min-width: 200px; }
        .metric-title { font-weight: bold; color: #666; }
        .metric-value { font-size: 1.2em; color: #007bff; }
        .success { color: #28a745; }
        .warning { color: #ffc107; }
        .danger { color: #dc3545; }
        .timestamp { color: #666; font-size: 0.9em; }
    </style>
</head>
<body>
    <div class="container">
        <h1>🚀 パフォーマンステスト結果</h1>
        <p class="timestamp">実行日時: {{.Timestamp.Format "2006-01-02 15:04:05"}}</p>
        
        <h2>📊 リクエスト統計</h2>
        <div class="metric">
            <div class="metric-title">総リクエスト数</div>
            <div class="metric-value">{{.TotalRequests}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">成功リクエスト</div>
            <div class="metric-value success">{{.SuccessRequests}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">失敗リクエスト</div>
            <div class="metric-value {{if gt .FailedRequests 0}}danger{{else}}success{{end}}">{{.FailedRequests}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">成功率</div>
            <div class="metric-value">{{printf "%.2f%%" (div (mul (toFloat .SuccessRequests) 100.0) (toFloat .TotalRequests))}}</div>
        </div>
        
        <h2>⚡ パフォーマンス指標</h2>
        <div class="metric">
            <div class="metric-title">平均応答時間</div>
            <div class="metric-value">{{.AverageResponse}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">最小応答時間</div>
            <div class="metric-value success">{{.MinResponse}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">最大応答時間</div>
            <div class="metric-value">{{.MaxResponse}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">RPS (req/s)</div>
            <div class="metric-value">{{printf "%.2f" .RequestsPerSecond}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">テスト実行時間</div>
            <div class="metric-value">{{.TestDuration}}</div>
        </div>
        
        <h2>💾 リソース使用量</h2>
        <div class="metric">
            <div class="metric-title">メモリ使用量</div>
            <div class="metric-value">{{printf "%.2f MB" (div (toFloatUint .MemoryUsage.Alloc) 1048576.0)}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">総メモリ割り当て</div>
            <div class="metric-value">{{printf "%.2f MB" (div (toFloatUint .MemoryUsage.TotalAlloc) 1048576.0)}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">GC実行回数</div>
            <div class="metric-value">{{.MemoryUsage.NumGC}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">Goroutine数</div>
            <div class="metric-value">{{.CPUUsage.NumGoroutine}}</div>
        </div>
        <div class="metric">
            <div class="metric-title">CPU数</div>
            <div class="metric-value">{{.CPUUsage.NumCPU}}</div>
        </div>
    </div>
</body>
</html>`
        
        t, err := template.New("report").Funcs(template.FuncMap{
                "div": func(a, b float64) float64 { return a / b },
                "mul": func(a, b float64) float64 { return a * b },
                "toFloat": func(i int64) float64 { return float64(i) },
                "toFloatUint": func(i uint64) float64 { return float64(i) },
        }).Parse(tmpl)
        if err != nil {
                fmt.Printf("テンプレート解析エラー: %v\n", err)
                return
        }
        
        file, err := os.Create(filename)
        if err != nil {
                fmt.Printf("HTMLファイル作成エラー: %v\n", err)
                return
        }
        defer file.Close()
        
        err = t.Execute(file, result)
        if err != nil {
                fmt.Printf("HTMLレポート生成エラー: %v\n", err)
                return
        }
        
        fmt.Printf("HTMLレポートを %s に保存しました\n", filename)
}