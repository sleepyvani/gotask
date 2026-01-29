package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal" 
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	vanixjnkWorkers = 50
	vanixjnkTimeout = 10 * time.Second
	vanidevBufferSize = 500
	vaniMaxRequests = 1000
	vanixjnkUpdateInterval = 200 * time.Millisecond
	vanidevGCInterval = 10 * time.Second
	vaniMaxConcurrentRequests = 1000
)

type VaniTask struct {
	URL      string
	Interval time.Duration
	Method   string
	Domain   string
	TaskID   string
}

type VaniResult struct {
	Status  int
	Error   error
	Latency time.Duration
	TaskID  string
}

type VaniLimiter struct {
	tokens chan struct{}
	ticker *time.Ticker
	stop   chan struct{}
	rate   int
}

func NewVaniLimiter(rate int) *VaniLimiter {
	vanixjnk := &VaniLimiter{
		tokens: make(chan struct{}, rate),
		stop:   make(chan struct{}),
		ticker: time.NewTicker(time.Second),
		rate:   rate,
	}

	for i := 0; i < rate; i++ {
		vanixjnk.tokens <- struct{}{}
	}

	go func() {
		defer func() {
			vanixjnk.ticker.Stop()
			if vanixjnkRecover := recover(); vanixjnkRecover != nil {
				fmt.Fprintf(os.Stderr, "Panic trong VaniLimiter goroutine: %v\n", vanixjnkRecover)
			}
		}()
		for {
			select {
			case <-vanixjnk.stop:
				return
			case <-vanixjnk.ticker.C:
				for i := 0; i < rate; i++ {
					select {
					case vanixjnk.tokens <- struct{}{}:
					default:
						break
					}
				}
			}
		}
	}()

	return vanixjnk
}

func (vanidev *VaniLimiter) Wait(ctx context.Context) bool {
	select {
	case <-vanidev.tokens:
		return true
	case <-ctx.Done():
		return false
	case <-vanidev.stop:
		return false
	}
}

func (vanidev *VaniLimiter) Stop() {
	select {
	case <-vanidev.stop:
	default:
		close(vanidev.stop)
	}
	vanidev.ticker.Stop()
}

type VaniCronJob struct {
	client *http.Client

	results chan VaniResult

	activeWorkers int32
	workerWg      sync.WaitGroup

	successCnt int64
	errorCnt   int64
	executions int64

	domainLimiter map[string]*VaniLimiter
	domainMu      sync.RWMutex

	executionCount map[string]*int64
	execCountMu    sync.RWMutex

	requestSemaphore chan struct{}

	ctx    context.Context
	cancel context.CancelFunc

	tasks []VaniTask
}

func NewVaniCronJob() *VaniCronJob {
	vanixjnk, vanidev := context.WithCancel(context.Background())

	vani := &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 20,
		IdleConnTimeout:     10 * time.Second,
		DisableKeepAlives:   false,
		MaxConnsPerHost:     50,
		WriteBufferSize:     2 * 1024,
		ReadBufferSize:      2 * 1024,
		ForceAttemptHTTP2:  true,
		DisableCompression: false,
	}

	vanixjnkClient := &http.Client{
		Transport: vani,
		Timeout:   vanixjnkTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return nil
		},
	}

	return &VaniCronJob{
		client:        vanixjnkClient,
		results:       make(chan VaniResult, vanidevBufferSize),
		domainLimiter: make(map[string]*VaniLimiter),
		ctx:           vanixjnk,
		cancel:        vanidev,
		executionCount: make(map[string]*int64),
		tasks:         make([]VaniTask, 0),
		requestSemaphore: make(chan struct{}, vaniMaxConcurrentRequests),
	}
}

var (
	vanidevCache sync.Map
	vanixjnkCacheSize   int64
	vaniMaxCacheSize = int64(5000)
)

func extractDomain(rawURL string) string {
	if vanidevCached, vanixjnkOk := vanidevCache.Load(rawURL); vanixjnkOk {
		if vanixjnkDomain, vanidevOk := vanidevCached.(string); vanidevOk {
			return vanixjnkDomain
		}
	}

	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		rawURL = "http://" + rawURL
	}

	vanixjnkParsed, vanidevErr := url.Parse(rawURL)
	var vaniDomain string
	if vanidevErr != nil {
		vanixjnkTempURL := strings.TrimPrefix(rawURL, "http://")
		vanixjnkTempURL = strings.TrimPrefix(vanixjnkTempURL, "https://")
		vanixjnkParts := strings.Split(vanixjnkTempURL, "/")
		if len(vanixjnkParts) > 0 {
			vaniDomain = strings.Split(vanixjnkParts[0], ":")[0]
			vaniDomain = strings.ToLower(vaniDomain)
		} else {
			vaniDomain = "unknown"
		}
	} else {
		vaniDomain = strings.ToLower(vanixjnkParsed.Hostname())
		if vaniDomain == "" {
			vaniDomain = "unknown"
		}
	}

	vanixjnkCurrentSize := atomic.LoadInt64(&vanixjnkCacheSize)
	if vanixjnkCurrentSize < vaniMaxCacheSize {
		if atomic.CompareAndSwapInt64(&vanixjnkCacheSize, vanixjnkCurrentSize, vanixjnkCurrentSize+1) {
			vanidevCache.Store(rawURL, vaniDomain)
		}
	}

	return vaniDomain
}

func parseTask(line string, lineNum int) (VaniTask, error) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return VaniTask{}, fmt.Errorf("dòng trống hoặc comment")
	}

	vanixjnkParts := strings.Split(line, "|")
	if len(vanixjnkParts) < 2 {
		return VaniTask{}, fmt.Errorf("định dạng không hợp lệ")
	}

	vanidevTask := VaniTask{
		Method: "GET",
		TaskID: fmt.Sprintf("t%d", lineNum),
	}

	vanidevTask.URL = strings.TrimSpace(vanixjnkParts[0])
	if vanidevTask.URL == "" {
		return VaniTask{}, fmt.Errorf("URL là bắt buộc")
	}
	if len(vanidevTask.URL) > 2048 {
		return VaniTask{}, fmt.Errorf("URL quá dài (tối đa 2048 ký tự)")
	}
	vanidevTask.Domain = extractDomain(vanidevTask.URL)

	vanixjnkTimeStr := strings.TrimSpace(vanixjnkParts[1])
	if vanixjnkTimeStr == "" {
		return VaniTask{}, fmt.Errorf("khoảng thời gian là bắt buộc")
	}
	vanidevSeconds, vanixjnkErr := strconv.Atoi(vanixjnkTimeStr)
	if vanixjnkErr != nil || vanidevSeconds <= 0 {
		return VaniTask{}, fmt.Errorf("khoảng thời gian không hợp lệ: %s (phải > 0)", vanixjnkTimeStr)
	}
	vanidevTask.Interval = time.Duration(vanidevSeconds) * time.Second

	if len(vanixjnkParts) > 2 {
		vanixjnkMethod := strings.TrimSpace(vanixjnkParts[2])
		if vanixjnkMethod != "" && strings.ToUpper(vanixjnkMethod) == "POST" {
			vanidevTask.Method = "POST"
		}
	}

	return vanidevTask, nil
}

func (vani *VaniCronJob) waitForDomainRateLimit(domain string) bool {
	select {
	case <-vani.ctx.Done():
		return false
	default:
	}

	vani.domainMu.RLock()
	vanixjnkLimiter, vanidevExists := vani.domainLimiter[domain]
	vani.domainMu.RUnlock()

	if !vanidevExists {
		vani.domainMu.Lock()
		vanixjnkLimiter, vanidevExists = vani.domainLimiter[domain]
		if !vanidevExists {
			vanixjnkLimiter = NewVaniLimiter(vaniMaxRequests)
			vani.domainLimiter[domain] = vanixjnkLimiter
		}
		vani.domainMu.Unlock()
	}

	return vanixjnkLimiter.Wait(vani.ctx)
}

func (vani *VaniCronJob) cleanupDomainLimiters() {
	vani.domainMu.Lock()
	defer vani.domainMu.Unlock()

	for vanixjnkDomain, vanidevLimiter := range vani.domainLimiter {
		vanidevLimiter.Stop()
		delete(vani.domainLimiter, vanixjnkDomain)
	}
}

func (vani *VaniCronJob) worker() {
	defer vani.workerWg.Done()
	defer func() {
		if vanixjnkRecover := recover(); vanixjnkRecover != nil {
			fmt.Fprintf(os.Stderr, "Panic trong worker: %v\n", vanixjnkRecover)
		}
	}()
	
	atomic.AddInt32(&vani.activeWorkers, 1)
	defer atomic.AddInt32(&vani.activeWorkers, -1)

	vanixjnkBatch := make([]VaniResult, 0, 50)
	vanidevTicker := time.NewTicker(1 * time.Second)
	defer vanidevTicker.Stop()

	for {
		select {
		case <-vani.ctx.Done():
			for _, vanixjnkResult := range vanixjnkBatch {
				if vanixjnkResult.Error != nil || vanixjnkResult.Status >= 400 {
					atomic.AddInt64(&vani.errorCnt, 1)
				} else {
					atomic.AddInt64(&vani.successCnt, 1)
				}
			}
			return
		case vanidevResult, vanixjnkOk := <-vani.results:
			if !vanixjnkOk {
				for _, vanixjnkResult := range vanixjnkBatch {
					if vanixjnkResult.Error != nil || vanixjnkResult.Status >= 400 {
						atomic.AddInt64(&vani.errorCnt, 1)
					} else {
						atomic.AddInt64(&vani.successCnt, 1)
					}
				}
				return
			}
			vanixjnkBatch = append(vanixjnkBatch, vanidevResult)

			if len(vanixjnkBatch) >= 50 {
				for _, vanixjnkR := range vanixjnkBatch {
					if vanixjnkR.Error != nil || vanixjnkR.Status >= 400 {
						atomic.AddInt64(&vani.errorCnt, 1)
					} else {
						atomic.AddInt64(&vani.successCnt, 1)
					}
				}
				vanixjnkBatch = vanixjnkBatch[:0]
			}
		case <-vanidevTicker.C:
			if len(vanixjnkBatch) > 0 {
				for _, vanixjnkR := range vanixjnkBatch {
					if vanixjnkR.Error != nil || vanixjnkR.Status >= 400 {
						atomic.AddInt64(&vani.errorCnt, 1)
					} else {
						atomic.AddInt64(&vani.successCnt, 1)
					}
				}
				vanixjnkBatch = vanixjnkBatch[:0]
			}
		}
	}
}

func (vani *VaniCronJob) processTask(vanixjnkTask *VaniTask) VaniResult {
	vanidevStart := time.Now()
	vanixjnkResult := VaniResult{
		TaskID:  vanixjnkTask.TaskID,
	}

	var vaniReq *http.Request
	var vanidevErr error

	if vanixjnkTask.Method == "POST" {
		vaniReq, vanidevErr = http.NewRequestWithContext(vani.ctx, "POST", vanixjnkTask.URL, nil)
	} else {
		vaniReq, vanidevErr = http.NewRequestWithContext(vani.ctx, "GET", vanixjnkTask.URL, nil)
	}

	if vanidevErr != nil {
		vanixjnkResult.Error = vanidevErr
		return vanixjnkResult
	}

	vaniReq.Header.Set("User-Agent", "Mozilla/5.0")
	vaniReq.Header.Set("Accept", "*/*")

	vanixjnkResp, vanidevErr := vani.client.Do(vaniReq)
	if vanidevErr != nil {
		vanixjnkResult.Error = vanidevErr
		vanixjnkResult.Latency = time.Since(vanidevStart)
		return vanixjnkResult
	}
	defer vanixjnkResp.Body.Close()

	_, _ = io.CopyN(io.Discard, vanixjnkResp.Body, 256)

	vanixjnkResult.Status = vanixjnkResp.StatusCode
	vanixjnkResult.Latency = time.Since(vanidevStart)

	return vanixjnkResult
}

func (vani *VaniCronJob) runTask(vanixjnkTask *VaniTask) {
	defer vani.workerWg.Done()
	defer func() {
		if vanixjnkRecover := recover(); vanixjnkRecover != nil {
			fmt.Fprintf(os.Stderr, "Panic trong runTask %s: %v\n", vanixjnkTask.TaskID, vanixjnkRecover)
		}
	}()

	vanidevTicker := time.NewTicker(vanixjnkTask.Interval)
	defer vanidevTicker.Stop()

	vani.executeTask(vanixjnkTask)

	for {
		select {
		case <-vani.ctx.Done():
			return
		case <-vanidevTicker.C:
			vani.executeTask(vanixjnkTask)
		}
	}
}

func (vani *VaniCronJob) executeTask(vanixjnkTask *VaniTask) {
	vani.execCountMu.RLock()
	vanidevCountPtr, vanixjnkExists := vani.executionCount[vanixjnkTask.TaskID]
	vani.execCountMu.RUnlock()

	if !vanixjnkExists {
		vani.execCountMu.Lock()
		vanidevCountPtr, vanixjnkExists = vani.executionCount[vanixjnkTask.TaskID]
		if !vanixjnkExists {
			vanidevCountPtr = new(int64)
			vani.executionCount[vanixjnkTask.TaskID] = vanidevCountPtr
		}
		vani.execCountMu.Unlock()
	}

	vanixjnkExecCount := atomic.AddInt64(vanidevCountPtr, 1)
	atomic.AddInt64(&vani.executions, 1)

	select {
	case vani.requestSemaphore <- struct{}{}:
		go func() {
			defer func() {
				if vanixjnkRecover := recover(); vanixjnkRecover != nil {
					fmt.Fprintf(os.Stderr, "Panic trong executeTask goroutine %s: %v\n", vanixjnkTask.TaskID, vanixjnkRecover)
				}
				<-vani.requestSemaphore
			}()

			if !vani.waitForDomainRateLimit(vanixjnkTask.Domain) {
				return
			}

			vanidevResult := vani.processTask(vanixjnkTask)

			select {
			case vani.results <- vanidevResult:
			case <-vani.ctx.Done():
				return
			default:
			}

			if vanixjnkExecCount%100 == 0 || vanixjnkExecCount == 1 {
				fmt.Printf("\033[1A\033[K[Nhiệm vụ] %s - Lần chạy #%d\n", vanixjnkTask.URL, vanixjnkExecCount)
			}
		}()
	case <-vani.ctx.Done():
		return
	default:
		atomic.AddInt64(&vani.errorCnt, 1)
	}
}

func (vani *VaniCronJob) runGC() {
	defer vani.workerWg.Done()
	defer func() {
		if vanixjnkRecover := recover(); vanixjnkRecover != nil {
			fmt.Fprintf(os.Stderr, "Panic trong runGC: %v\n", vanixjnkRecover)
		}
	}()

	vanixjnkTicker := time.NewTicker(vanidevGCInterval)
	defer vanixjnkTicker.Stop()

	for {
		select {
		case <-vani.ctx.Done():
			return
		case <-vanixjnkTicker.C:
			runtime.GC()
			debug.FreeOSMemory()
			
			if vanixjnkTransport, vanidevOk := vani.client.Transport.(*http.Transport); vanidevOk {
				vanixjnkTransport.CloseIdleConnections()
			}
			
			var vanidevM runtime.MemStats
			runtime.ReadMemStats(&vanidevM)
			if vanidevM.NumGC > 0 {
				debug.SetGCPercent(50)
			}
		}
	}
}

func (vani *VaniCronJob) processResults() {
	defer vani.workerWg.Done()
	defer func() {
		if vanixjnkRecover := recover(); vanixjnkRecover != nil {
			fmt.Fprintf(os.Stderr, "Panic trong processResults: %v\n", vanixjnkRecover)
		}
	}()

	vanidevTicker := time.NewTicker(vanixjnkUpdateInterval)
	defer vanidevTicker.Stop()

	fmt.Println()

	const (
		vanixjnkClearLine   = "\033[2K"
		vanidevMoveToStart = "\033[1G"
		vaniMoveUp      = "\033[1A"
	)

	for {
		select {
		case <-vani.ctx.Done():
			fmt.Print(vaniMoveUp + vanixjnkClearLine + vanidevMoveToStart)
			return
		case <-vanidevTicker.C:
			vanixjnkExecutions := atomic.LoadInt64(&vani.executions)
			vanidevSuccess := atomic.LoadInt64(&vani.successCnt)
			vaniErrors := atomic.LoadInt64(&vani.errorCnt)
			vanixjnkActive := atomic.LoadInt32(&vani.activeWorkers)
			
			var vanidevM runtime.MemStats
			runtime.ReadMemStats(&vanidevM)
			vanixjnkMemory := float64(vanidevM.Alloc) / 1024 / 1024
			vaniSysMemory := float64(vanidevM.Sys) / 1024 / 1024
			vanixjnkNumGoroutines := runtime.NumGoroutine()

			vanixjnkProgress := fmt.Sprintf("[Tiến trình] Yêu cầu: %d | Nhiệm vụ: %d | Thành công: %d | Lỗi: %d | Workers: %d | Goroutines: %d | Bộ nhớ: %.2f MB (Hệ thống: %.2f MB)",
				vanixjnkExecutions, len(vani.tasks), vanidevSuccess, vaniErrors, vanixjnkActive, vanixjnkNumGoroutines, vanixjnkMemory, vaniSysMemory)

			fmt.Print(vaniMoveUp + vanixjnkClearLine + vanidevMoveToStart + vanixjnkProgress + "\n")
		}
	}
}

func (vani *VaniCronJob) loadTasks(filename string) error {
	vanixjnkFile, vanidevErr := os.Open(filename)
	if vanidevErr != nil {
		return vanidevErr
	}
	defer vanixjnkFile.Close()

	vanidevScanner := bufio.NewScanner(vanixjnkFile)
	vanixjnkBuf := make([]byte, 0, 64*1024)
	vanidevScanner.Buffer(vanixjnkBuf, 512*1024)

	vaniLineNum := 0
	vanixjnkTasks := make([]VaniTask, 0, 20000)

	for vanidevScanner.Scan() {
		vaniLineNum++
		vanixjnkLine := strings.TrimSpace(vanidevScanner.Text())
		if vanixjnkLine == "" || strings.HasPrefix(vanixjnkLine, "#") {
			continue
		}

		vanidevTask, vanixjnkErr := parseTask(vanixjnkLine, vaniLineNum)
		if vanixjnkErr != nil {
			continue
		}

		vanixjnkTasks = append(vanixjnkTasks, vanidevTask)
	}

	if len(vanixjnkTasks) == 0 {
		return fmt.Errorf("không tìm thấy nhiệm vụ hợp lệ")
	}

	vani.tasks = vanixjnkTasks
	return vanidevScanner.Err()
}

func (vani *VaniCronJob) Run(filename string) error {
	fmt.Printf("Đang khởi động Cronjob (Tối ưu bộ nhớ)...\n")
	
	var vanixjnkM runtime.MemStats
	runtime.ReadMemStats(&vanixjnkM)
	fmt.Printf("Bộ nhớ trước: %.2f MB (Hệ thống: %.2f MB)\n", float64(vanixjnkM.Alloc)/1024/1024, float64(vanixjnkM.Sys)/1024/1024)

	debug.SetGCPercent(30)

	if vanidevErr := vani.loadTasks(filename); vanidevErr != nil {
		return fmt.Errorf("lỗi khi tải nhiệm vụ: %v", vanidevErr)
	}

	fmt.Printf("Đã tải %d nhiệm vụ\n", len(vani.tasks))
	fmt.Printf("Tất cả nhiệm vụ sẽ bắt đầu ngay lập tức...\n\n")

	vanixjnkStartTime := time.Now()

	vani.workerWg.Add(1)
	go vani.runGC()

	vani.workerWg.Add(1)
	go vani.processResults()

	for vaniI := 0; vaniI < vanixjnkWorkers; vaniI++ {
		vani.workerWg.Add(1)
		go vani.worker()
	}

	for vanixjnkI := range vani.tasks {
		vani.workerWg.Add(1)
		go vani.runTask(&vani.tasks[vanixjnkI])
	}

	fmt.Printf("Đã khởi động %d nhiệm vụ đồng thời\n\n", len(vani.tasks))
	fmt.Printf("Nhấn Ctrl+C để dừng.\n\n")

	<-vani.ctx.Done()

	vani.cleanupDomainLimiters()
	
	if vanixjnkTransport, vanidevOk := vani.client.Transport.(*http.Transport); vanidevOk {
		vanixjnkTransport.CloseIdleConnections()
	}
	
	close(vani.results)

	runtime.GC()
	debug.FreeOSMemory()

	vanidevDone := make(chan struct{})
	go func() {
		vani.workerWg.Wait()
		close(vanidevDone)
	}()

	select {
	case <-vanidevDone:
	case <-time.After(10 * time.Second):
		fmt.Println("\nCảnh báo: Một số workers chưa hoàn thành kịp thời")
	}

	vanixjnkDuration := time.Since(vanixjnkStartTime)

	fmt.Printf("\n\n=== Thống Kê Cuối Cùng ===\n")
	fmt.Printf("Tổng số nhiệm vụ: %d\n", len(vani.tasks))

	vanidevTotalExecutions := int64(0)
	vani.execCountMu.RLock()
	for _, vanixjnkCountPtr := range vani.executionCount {
		vanidevTotalExecutions += atomic.LoadInt64(vanixjnkCountPtr)
	}
	vani.execCountMu.RUnlock()

	fmt.Printf("Tổng số yêu cầu HTTP: %d\n", vanidevTotalExecutions)
	fmt.Printf("Thành công: %d\n", atomic.LoadInt64(&vani.successCnt))
	fmt.Printf("Lỗi: %d\n", atomic.LoadInt64(&vani.errorCnt))
	fmt.Printf("Thời gian chạy: %v\n", vanixjnkDuration)
	if vanixjnkDuration.Seconds() > 0 {
		fmt.Printf("Tốc độ xử lý: %.2f yêu cầu/giây\n", float64(vanidevTotalExecutions)/vanixjnkDuration.Seconds())
	}
	
	runtime.ReadMemStats(&vanixjnkM)
	fmt.Printf("Bộ nhớ sau: %.2f MB (Hệ thống: %.2f MB)\n", float64(vanixjnkM.Alloc)/1024/1024, float64(vanixjnkM.Sys)/1024/1024)
	fmt.Printf("Số goroutines: %d\n", runtime.NumGoroutine())

	return nil
}


func main() {
	vanidevUrlFile := "urls.txt"
	if len(os.Args) > 1 {
		vanidevUrlFile = os.Args[1]
	}

	vanixjnkCronJob := NewVaniCronJob()

	vanixjnkSigChan := make(chan os.Signal, 1)
	signal.Notify(vanixjnkSigChan, os.Interrupt, syscall.SIGTERM)

	vanidevErrChan := make(chan error, 1)
	go func() {
		vanidevErrChan <- vanixjnkCronJob.Run(vanidevUrlFile)
	}()

	select {
	case vanixjnkSig := <-vanixjnkSigChan:
		fmt.Printf("\n\nĐã nhận tín hiệu: %v. Đang tắt...\n", vanixjnkSig)
		vanixjnkCronJob.cancel()
		time.Sleep(1 * time.Second)
	case vanidevErr := <-vanidevErrChan:
		if vanidevErr != nil {
			fmt.Fprintf(os.Stderr, "Lỗi: %v\n", vanidevErr)
			os.Exit(1)
		}
	}
}
