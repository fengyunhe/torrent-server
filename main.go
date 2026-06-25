package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Task 表示一个下载任务
type Task struct {
	InfoHash   string    `json:"info_hash"`
	Magnet     string    `json:"magnet"`
	Name       string    `json:"name"`
	Status     string    `json:"status"`     // pending, downloading, ready, complete, error
	Progress   float64   `json:"progress"`   // 0-100
	SpeedDown  int64     `json:"speed_down"` // bytes/s
	Peers      int       `json:"peers"`
	FilePath   string    `json:"file_path"`  // 视频文件路径
	FileSize   int64     `json:"file_size"`
	Error      string    `json:"error,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	ReadyAt    time.Time `json:"ready_at,omitempty"`

	aria2Gid string // aria2 内部 gid
}

var (
	tasks      = make(map[string]*Task)
	tasksMutex sync.RWMutex
	dataDir    string
	port       = 18080
	aria2Rpc   = "http://localhost:6800/jsonrpc"
	aria2Token = ""

	// 默认 tracker 列表，加速磁力链接 metadata 获取
	defaultTrackers = []string{
		"udp://tracker.opentrackr.org:1337/announce",
		"udp://open.demonii.com:1337/announce",
		"udp://tracker.torrent.eu.org:451/announce",
		"udp://tracker.bt4g.com:2095/announce",
		"udp://open.stealth.si:80/announce",
		"udp://tracker.pirateparty.gr:6969/announce",
		"udp://tracker.cyberia.is:6969/announce",
		"udp://exodus.desync.com:6969/announce",
		"udp://tracker.openbittorrent.com:6969/announce",
		"udp://tracker.tiny-vps.com:6969/announce",
		"udp://tracker.moeking.me:6969/announce",
		"udp://explodie.org:6969/announce",
		"udp://tracker.filemail.com:6969/announce",
		"udp://tracker.dler.org:80/announce",
		"udp://p4p.arenabg.com:1337/announce",
		"udp://retracker.hotplug.ru:2710/announce",
		"udp://tracker.skyts.net:6969/announce",
		"udp://tracker.leechshield.link:443/announce",
		"https://tracker.aburaya.live:443/announce",
		"wss://tracker.openwebtorrent.com:443/announce",
	}
)

func main() {
	// 数据目录
	home, _ := os.UserHomeDir()
	dataDir = filepath.Join(home, ".torrent-server", "data")
	os.MkdirAll(dataDir, 0755)

	// 启动 aria2 daemon
	startAria2()

	// 等待 aria2 RPC 就绪
	waitAria2Ready()

	// 路由
	http.HandleFunc("/api/add", handleAddMagnet)
	http.HandleFunc("/api/tasks", handleListTasks)
	http.HandleFunc("/api/task/", handleTaskDetail)
	http.HandleFunc("/api/delete/", handleDeleteTask)
	http.HandleFunc("/api/stream/", handleStream)
	http.HandleFunc("/api/status", handleStatus)
	http.HandleFunc("/", handleIndex)

	// 启动后台监控
	go monitorTasks()

	// 获取本机 IP
	host := getLocalIP()
	if host == "" {
		host = "0.0.0.0"
	}

	addr := fmt.Sprintf(":%d", port)
	log.Printf("=== Torrent Server 启动 ===")
	log.Printf("监听地址: http://%s%s", host, addr)
	log.Printf("TV APP 服务器地址: http://%s:%d", host, port)
	log.Printf("数据目录: %s", dataDir)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// startAria2 启动 aria2 daemon
func startAria2() {
	// 检查 aria2c 是否存在
	aria2Path, err := exec.LookPath("aria2c")
	if err != nil {
		log.Fatalf("找不到 aria2c，请先安装 aria2: brew install aria2")
	}

	// 启动 aria2 daemon
	cmd := exec.Command(aria2Path,
		"--enable-rpc=true",
		"--rpc-listen-port=6800",
		"--rpc-allow-origin-all=true",
		"--rpc-listen-all=true",
		"--max-concurrent-downloads=3",
		"--seed-time=0",
		"--dir="+dataDir,
		"--daemon=true",
		"--log=/tmp/aria2.log",
		// 优化磁力链接下载
		"--enable-dht=true",
		"--enable-dht6=false",
		"--bt-enable-lpd=true",
		"--listen-port=6881-6999",
		"--dht-listen-port=6881",
		"--bt-max-peers=80",
		"--peer-id-prefix=-aria2-",
		"--user-agent=aria2",
		"--bt-request-peer-speed-limit=1M",
		"--bt-max-open-files=100",
		"--file-allocation=falloc",
		"--allow-overwrite=true",
		"--bt-tracker-timeout=30",
		"--bt-tracker-connect-timeout=10",
		"--max-tries=30",
		"--retry-wait=3",
		"--timeout=60",
		"--connect-timeout=15",
		"--lowest-speed-limit=0",
		"--max-connection-per-server=16",
		"--min-split-size=1M",
		"--split=16",
	)

	err = cmd.Start()
	if err != nil {
		log.Printf("启动 aria2 daemon 失败（可能已运行）: %v", err)
	} else {
		log.Printf("aria2 daemon 已启动 (PID: %d)", cmd.Process.Pid)
	}
}

// waitAria2Ready 等待 aria2 RPC 服务就绪
func waitAria2Ready() {
	for i := 0; i < 30; i++ {
		if isAria2Ready() {
			log.Printf("aria2 RPC 已就绪")
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	log.Fatalf("aria2 RPC 无法在 15 秒内就绪，请检查 aria2 是否正常运行")
}

func isAria2Ready() bool {
	req := aria2Request{"aria2.getVersion", []interface{}{}}
	resp, err := aria2Call(req)
	return err == nil && resp != nil
}

// aria2Request JSON-RPC 请求
type aria2Request struct {
	Method string        `json:"method"`
	Params []interface{} `json:"params"`
}

// aria2Response JSON-RPC 响应
type aria2Response struct {
	ID     string          `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// aria2Call 调用 aria2 RPC
func aria2Call(req aria2Request) (*aria2Response, error) {
	payload := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      "1",
		"method":  req.Method,
		"params":  req.Params,
	}
	body, _ := json.Marshal(payload)

	resp, err := http.Post(aria2Rpc, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result aria2Response
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if result.Error != nil {
		return nil, fmt.Errorf("aria2 error %d: %s", result.Error.Code, result.Error.Message)
	}
	return &result, nil
}

// handleAddMagnet 添加磁力链接
func handleAddMagnet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Magnet string `json:"magnet"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "无效的请求", http.StatusBadRequest)
		return
	}

	magnet := strings.TrimSpace(req.Magnet)
	if magnet == "" || !strings.HasPrefix(magnet, "magnet:") {
		http.Error(w, "无效的磁力链接", http.StatusBadRequest)
		return
	}

	// 解析 infohash
	infoHash := parseInfoHash(magnet)
	if infoHash == "" {
		http.Error(w, "无法解析磁力链接的 infohash", http.StatusBadRequest)
		return
	}

	tasksMutex.Lock()
	defer tasksMutex.Unlock()

	if _, exists := tasks[infoHash]; exists {
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"message": "任务已存在",
			"task":    tasks[infoHash],
		})
		return
	}

	// 通过 aria2 添加磁力链接，自动追加默认 tracker
	magnet = appendTrackers(magnet)

	// 尝试从 itorrents.org 获取 .torrent 文件
	torrentURL := fmt.Sprintf("https://itorrents.org/torrent/%s.torrent", infoHash)
	torrentPath := filepath.Join(dataDir, infoHash+".torrent")

	params := []interface{}{}
	if aria2Token != "" {
		params = append(params, "token:"+aria2Token)
	}

	downloadURL := magnet
	useTorrent := false
	if downloadTorrentFile(torrentURL, torrentPath) {
		log.Printf("成功获取 .torrent 文件: %s", torrentPath)
		useTorrent = true
	} else {
		log.Printf("获取 .torrent 文件失败，使用磁力链接")
	}

	if useTorrent {
		// 用 addTorrent 添加 .torrent 文件（需要 base64 编码）
		torrentData, err := os.ReadFile(torrentPath)
		if err != nil {
			http.Error(w, "读取 .torrent 文件失败: "+err.Error(), http.StatusInternalServerError)
			return
		}
		params = append(params, base64.StdEncoding.EncodeToString(torrentData))
		params = append(params, []string{}) // uris
		params = append(params, map[string]interface{}{"dir": dataDir})
	} else {
		params = append(params, []string{downloadURL})
		params = append(params, map[string]interface{}{"dir": dataDir})
	}

	method := "aria2.addUri"
	if useTorrent {
		method = "aria2.addTorrent"
	}

	resp, err := aria2Call(aria2Request{method, params})
	if err != nil {
		http.Error(w, "添加任务失败: "+err.Error(), http.StatusInternalServerError)
		return
	}

	var gid string
	json.Unmarshal(resp.Result, &gid)

	task := &Task{
		InfoHash:  infoHash,
		Magnet:    magnet,
		Status:    "downloading",
		Progress:  0,
		CreatedAt: time.Now(),
		aria2Gid:  gid,
	}
	tasks[infoHash] = task

	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": "任务添加成功",
		"task":    task,
	})
}

// handleListTasks 列出所有任务
func handleListTasks(w http.ResponseWriter, r *http.Request) {
	tasksMutex.RLock()
	defer tasksMutex.RUnlock()

	list := make([]*Task, 0, len(tasks))
	for _, t := range tasks {
		list = append(list, t)
	}

	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"tasks":   list,
	})
}

// handleTaskDetail 获取单个任务详情
func handleTaskDetail(w http.ResponseWriter, r *http.Request) {
	infoHash := strings.TrimPrefix(r.URL.Path, "/api/task/")
	tasksMutex.RLock()
	task, exists := tasks[infoHash]
	tasksMutex.RUnlock()

	if !exists {
		http.Error(w, "任务不存在", http.StatusNotFound)
		return
	}

	// 主动刷新一次状态
	refreshTaskStatus(task)

	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"task":    task,
	})
}

// handleDeleteTask 删除任务
func handleDeleteTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete && r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	infoHash := strings.TrimPrefix(r.URL.Path, "/api/delete/")
	tasksMutex.Lock()
	defer tasksMutex.Unlock()

	task, exists := tasks[infoHash]
	if !exists {
		http.Error(w, "任务不存在", http.StatusNotFound)
		return
	}

	// 通过 aria2 删除任务
	if task.aria2Gid != "" {
		params := []interface{}{}
		if aria2Token != "" {
			params = append(params, "token:"+aria2Token)
		}
		params = append(params, task.aria2Gid)
		aria2Call(aria2Request{"aria2.remove", params})
	}
	delete(tasks, infoHash)

	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": "任务已删除",
	})
}

// handleStream HTTP 流式播放
func handleStream(w http.ResponseWriter, r *http.Request) {
	infoHash := strings.TrimPrefix(r.URL.Path, "/api/stream/")

	tasksMutex.RLock()
	task, exists := tasks[infoHash]
	tasksMutex.RUnlock()

	if !exists {
		http.Error(w, "任务不存在", http.StatusNotFound)
		return
	}

	// 刷新状态以获取最新文件路径
	refreshTaskStatus(task)

	if task.FilePath == "" {
		http.Error(w, "文件尚未就绪，请稍后再试", http.StatusServiceUnavailable)
		return
	}

	file, err := os.Open(task.FilePath)
	if err != nil {
		http.Error(w, "无法打开文件: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		http.Error(w, "无法获取文件信息: "+err.Error(), http.StatusInternalServerError)
		return
	}

	fileSize := stat.Size()
	contentType := getContentType(task.FilePath)

	// 处理 Range 请求
	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" {
		var start, end int64
		_, err := fmt.Sscanf(rangeHeader, "bytes=%d-%d", &start, &end)
		if err != nil {
			_, err = fmt.Sscanf(rangeHeader, "bytes=%d-", &start)
			if err != nil {
				http.Error(w, "Invalid Range", http.StatusBadRequest)
				return
			}
			end = fileSize - 1
		}

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
		w.WriteHeader(http.StatusPartialContent)

		file.Seek(start, 0)
		io.CopyN(w, file, end-start+1)
		return
	}

	// 非 Range 请求
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
	io.Copy(w, file)
}

// handleStatus 服务状态
func handleStatus(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":   true,
		"version":   "1.0.0-aria2",
		"tasks":     len(tasks),
		"timestamp": time.Now().Unix(),
	})
}

// handleIndex 首页
func handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, indexHTML)
}

// monitorTasks 后台监控任务状态
func monitorTasks() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		tasksMutex.Lock()
		for _, task := range tasks {
			refreshTaskStatus(task)
		}
		tasksMutex.Unlock()
	}
}

// refreshTaskStatus 刷新单个任务状态
func refreshTaskStatus(task *Task) {
	if task.aria2Gid == "" {
		return
	}

	params := []interface{}{}
	if aria2Token != "" {
		params = append(params, "token:"+aria2Token)
	}
	params = append(params, task.aria2Gid)

	resp, err := aria2Call(aria2Request{"aria2.tellStatus", params})
	if err != nil {
		task.Status = "error"
		task.Error = err.Error()
		return
	}

	var status struct {
		Status           string `json:"status"`
		TotalLength      string `json:"totalLength"`
		CompletedLength  string `json:"completedLength"`
		DownloadSpeed    string `json:"downloadSpeed"`
		Connections      string `json:"connections"`
		NumSeeders       string `json:"numSeeders"`
		Files            []struct {
			Path    string `json:"path"`
			Length  string `json:"length"`
			CompletedLength string `json:"completedLength"`
		} `json:"files"`
		Bittorrent *struct {
			Info *struct {
				Name string `json:"name"`
			} `json:"info"`
		} `json:"bittorrent"`
	}
	if err := json.Unmarshal(resp.Result, &status); err != nil {
		return
	}

	totalLen, _ := strconv.ParseInt(status.TotalLength, 10, 64)
	completedLen, _ := strconv.ParseInt(status.CompletedLength, 10, 64)
	speed, _ := strconv.ParseInt(status.DownloadSpeed, 10, 64)
	seeders, _ := strconv.Atoi(status.NumSeeders)

	task.SpeedDown = speed
	task.Peers = seeders
	task.FileSize = totalLen

	if totalLen > 0 {
		task.Progress = float64(completedLen) / float64(totalLen) * 100
	}

	// 映射状态
	switch status.Status {
	case "active":
		task.Status = "downloading"
	case "waiting", "paused":
		task.Status = "pending"
	case "complete":
		task.Status = "complete"
	case "error":
		task.Status = "error"
	}

	// 更新文件名和路径
	if status.Bittorrent != nil && status.Bittorrent.Info != nil {
		task.Name = status.Bittorrent.Info.Name
	}

	// 找到最大的视频文件
	var maxFile struct {
		Path   string
		Length int64
	}
	for _, f := range status.Files {
		flen, _ := strconv.ParseInt(f.Length, 10, 64)
		if flen > maxFile.Length {
			maxFile.Path = f.Path
			maxFile.Length = flen
		}
	}
	if maxFile.Path != "" {
		task.FilePath = maxFile.Path
	}

	// 检测 metadata 下载完成（磁力链接先获取 metadata）
	// aria2 在 pause-metadata=false 时，metadata 完成后会自动开始下载实际文件
	// 此时任务 GID 会变化，我们需要更新 GID
	if (status.Status == "complete" || status.Status == "paused") && maxFile.Path != "" && strings.Contains(maxFile.Path, "[METADATA]") {
		// metadata 已获取，aria2 应该自动开始下载，先 unpause
		if status.Status == "paused" {
			params2 := []interface{}{}
			if aria2Token != "" {
				params2 = append(params2, "token:"+aria2Token)
			}
			params2 = append(params2, task.aria2Gid)
			aria2Call(aria2Request{"aria2.unpause", params2})
		}
		task.Status = "downloading"
		task.Progress = 0
		return
	}

	// 如果下载进度超过 2% 且文件路径已知，标记为 ready（可以边下边播）
	if task.Status == "downloading" && task.FilePath != "" && task.Progress > 2 {
		task.Status = "ready"
		if task.ReadyAt.IsZero() {
			task.ReadyAt = time.Now()
		}
	}
	if task.Status == "complete" {
		task.Status = "ready"
	}
}

// startDownloadFromMetadata 从 metadata 文件启动真正的下载
func startDownloadFromMetadata(task *Task, metadataVirtualPath string) {
	// aria2 在 bt-save-metadata=true 时会把 metadata 保存到磁盘
	// 尝试多种路径查找 .torrent 文件
	infoHash := task.InfoHash
	var torrentPath string

	// 搜索路径：dataDir 及子目录
	searchDirs := []string{dataDir, filepath.Join(dataDir, "Sintel"), filepath.Dir(metadataVirtualPath)}
	for _, dir := range searchDirs {
		// 按规则查找: {name}.torrent 或 {infoHash}.torrent
		patterns := []string{
			filepath.Join(dir, infoHash+".torrent"),
			filepath.Join(dir, "Sintel.torrent"),
			filepath.Join(dir, strings.ToLower(infoHash)+".torrent"),
		}
		for _, p := range patterns {
			if _, err := os.Stat(p); err == nil {
				torrentPath = p
				break
			}
		}
		if torrentPath != "" {
			break
		}
	}

	// 如果找不到精确文件，搜索 dataDir 下所有 .torrent
	if torrentPath == "" {
		_ = filepath.Walk(dataDir, func(path string, fi os.FileInfo, err error) error {
			if err != nil || torrentPath != "" {
				return nil
			}
			if !fi.IsDir() && strings.HasSuffix(strings.ToLower(path), ".torrent") {
				// 比较文件大小，metadata 应该比较小
				if fi.Size() > 0 && fi.Size() < 100000 {
					torrentPath = path
				}
			}
			return nil
		})
	}

	if torrentPath == "" {
		log.Printf("未找到 metadata 保存的 .torrent 文件，在 dataDir 下搜索:")
		files, _ := filepath.Glob(filepath.Join(dataDir, "*", "*.torrent"))
		for _, f := range files {
			log.Printf("  found: %s", f)
		}
		// 递归搜索
		allFiles, _ := filepath.Glob(filepath.Join(dataDir, "**", "*.torrent"))
		for _, f := range allFiles {
			log.Printf("  found deep: %s", f)
		}
		task.Status = "error"
		task.Error = "未找到 .torrent 文件"
		return
	}
	log.Printf("找到 .torrent 文件: %s", torrentPath)

	// 删除旧 aria2 任务
	if task.aria2Gid != "" {
		params := []interface{}{}
		if aria2Token != "" {
			params = append(params, "token:"+aria2Token)
		}
		params = append(params, task.aria2Gid)
		aria2Call(aria2Request{"aria2.removeDownloadResult", params})
	}

	// 用 .torrent 文件创建新的下载任务
	params := []interface{}{}
	if aria2Token != "" {
		params = append(params, "token:"+aria2Token)
	}
	params = append(params, []string{"file://" + torrentPath})
	params = append(params, map[string]interface{}{
		"dir":       dataDir,
		"seed-time": "0",
	})

	resp, err := aria2Call(aria2Request{"aria2.addUri", params})
	if err != nil {
		log.Printf("从 metadata 启动下载失败: %v", err)
		task.Status = "error"
		task.Error = err.Error()
		return
	}

	var newGid string
	json.Unmarshal(resp.Result, &newGid)
	task.aria2Gid = newGid
	task.Status = "downloading"
	task.Progress = 0
	task.FilePath = ""
	task.FileSize = 0
	log.Printf("从 metadata 启动下载成功, GID=%s", newGid)
}

// downloadTorrentFile 从 URL 下载 .torrent 文件到本地
func downloadTorrentFile(url, savePath string) bool {
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return false
	}

	f, err := os.Create(savePath)
	if err != nil {
		return false
	}
	defer f.Close()

	_, err = io.Copy(f, resp.Body)
	return err == nil
}

// appendTrackers 为磁力链接追加默认 tracker
func appendTrackers(magnet string) string {
	// 检查已有 tr 参数
	lower := strings.ToLower(magnet)
	for _, tr := range defaultTrackers {
		if !strings.Contains(lower, strings.ToLower(tr)) {
			magnet += "&tr=" + url.QueryEscape(tr)
		}
	}
	return magnet
}

// parseInfoHash 从磁力链接中解析 infohash
func parseInfoHash(magnet string) string {
	// magnet:?xt=urn:btih:HASH&dn=...
	idx := strings.Index(magnet, "urn:btih:")
	if idx < 0 {
		return ""
	}
	hash := magnet[idx+9:]
	// 取到 & 或字符串结束
	if amp := strings.IndexAny(hash, "&"); amp > 0 {
		hash = hash[:amp]
	}
	return strings.ToLower(hash)
}

// getContentType 根据文件扩展名获取 Content-Type
func getContentType(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".mp4":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".avi":
		return "video/x-msvideo"
	case ".mov":
		return "video/quicktime"
	case ".wmv":
		return "video/x-ms-wmv"
	case ".flv":
		return "video/x-flv"
	case ".webm":
		return "video/webm"
	case ".ts":
		return "video/mp2t"
	default:
		return "application/octet-stream"
	}
}

// getLocalIP 获取本机局域网 IP
func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return ""
}

const indexHTML = `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>Torrent Server</title>
<style>
body{font-family:sans-serif;max-width:800px;margin:40px auto;padding:0 20px;background:#1a1a1a;color:#fff}
h1{color:#4CAF50}input{width:100%;padding:10px;margin:10px 0;background:#333;color:#fff;border:1px solid #555}
button{padding:10px 20px;background:#4CAF50;color:#fff;border:none;cursor:pointer}
button:hover{background:#45a049}
table{width:100%;border-collapse:collapse;margin-top:20px}
th,td{padding:10px;text-align:left;border-bottom:1px solid #444}
th{background:#333}
.status-ready{color:#4CAF50}.status-downloading{color:#FFC107}
.status-pending{color:#999}.status-error{color:#f44336}
a{color:#4CAF50;text-decoration:none}
a:hover{text-decoration:underline}
</style>
</head>
<body>
<h1>Torrent Server (aria2)</h1>
<p>磁力链接中转服务，支持 TV 边下边播</p>

<h3>添加磁力链接</h3>
<input type="text" id="magnet" placeholder="magnet:?xt=urn:btih:...">
<button onclick="addTask()">添加</button>

<h3>任务列表</h3>
<table>
<thead><tr><th>名称</th><th>状态</th><th>进度</th><th>速度</th><th>操作</th></tr></thead>
<tbody id="tasks"></tbody>
</table>

<script>
function addTask(){
  const magnet = document.getElementById('magnet').value.trim();
  if(!magnet) return;
  fetch('/api/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({magnet})})
    .then(r=>r.json()).then(d=>{alert(d.message);document.getElementById('magnet').value='';loadTasks();});
}
function deleteTask(hash){
  if(!confirm('确定删除?')) return;
  fetch('/api/delete/'+hash,{method:'DELETE'}).then(()=>loadTasks());
}
function loadTasks(){
  fetch('/api/tasks').then(r=>r.json()).then(d=>{
    const tbody = document.getElementById('tasks');
    tbody.innerHTML = '';
    d.tasks.forEach(t=>{
      const row = document.createElement('tr');
      const statusClass = 'status-' + t.status;
      const streamLink = (t.status === 'ready' || t.status === 'complete') ? '<a href="/api/stream/' + t.info_hash + '" target="_blank">播放</a>' : '-';
      row.innerHTML = '<td>' + (t.name || t.info_hash.substring(0,16)) + '</td>' +
        '<td class="' + statusClass + '">' + t.status + '</td>' +
        '<td>' + t.progress.toFixed(1) + '%</td>' +
        '<td>' + formatSpeed(t.speed_down) + '</td>' +
        '<td>' + streamLink + ' <button onclick="deleteTask(\'' + t.info_hash + '\')">删除</button></td>';
      tbody.appendChild(row);
    });
  });
}
function formatSpeed(bps){
  if(bps<1024) return bps+' B/s';
  if(bps<1024*1024) return (bps/1024).toFixed(1)+' KB/s';
  return (bps/(1024*1024)).toFixed(1)+' MB/s';
}
setInterval(loadTasks, 3000);
loadTasks();
</script>
</body>
</html>
`
