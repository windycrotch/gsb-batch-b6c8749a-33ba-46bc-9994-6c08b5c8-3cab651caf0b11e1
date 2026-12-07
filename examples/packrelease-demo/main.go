// SPDX-License-Identifier: GPL-3.0-or-later

// Command packrelease-demo is a repeatable, self-contained local sample for the
// atomic SQLite pack release mechanism.
//
// It creates a fresh temporary release store, prepares two (plus one extra for
// the concurrency check) generations of pack files, and drives the real
// packrelease.Store and packrelease.Handler over HTTP to demonstrate:
//
//  1. a successful atomic switch (list and download move together),
//  2. a failed switch with rollback (the old generation keeps serving and the
//     failed new files never appear in the list),
//  3. a switch happening while a large download is in flight (the running
//     response is pinned to the generation it started from),
//
// while modeling the external refresh process and the long-running server as
// two separate Store instances sharing the same on-disk pointer — exactly the
// handoff used by cmd/packpublish + the server's pointer watcher.
//
// Run it with:
//
//	go run ./examples/packrelease-demo
//
// The temporary directory is printed and kept on disk so the generation and
// pointer layout can be inspected afterwards. The command exits non-zero if any
// invariant is violated.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/scribe-org/scribe-server/internal/packrelease"
)

// payload builds a deterministic payload of exactly size bytes.
func payload(tag string, size int) []byte {
	block := []byte(tag + "|0123456789-abcdefghijklmnopqrstuvwxyz-0123456789\n")
	out := make([]byte, size)
	for i := range out {
		out[i] = block[i%len(block)]
	}
	return out
}

func main() {
	os.Exit(execute())
}

// execute runs the full two/three-generation sample and returns the process
// exit code. It is split from main so the same repeatable sample is exercised
// by go test (see main_test.go).
func execute() int {
	gin.SetMode(gin.ReleaseMode)
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "\n❌ 样例校验失败: %v\n", err)
		return 1
	}
	fmt.Println("\n🎉 样例全部通过：原子切换、失败回退、并发传输隔离均符合预期。")
	return 0
}

func run() error {
	root, err := os.MkdirTemp("", "scribe-pack-release-demo-*")
	if err != nil {
		return err
	}
	fmt.Printf("📁 临时发布根目录（可事后检查）: %s\n", root)
	fmt.Println("   布局: current.json(原子指针) + generations/<id>/<完整批次> + staging/<批次>/")

	// publisher 模拟外部刷新流程（等价于 cmd/packpublish 进程）；
	// serverStore 模拟长期运行的 Scribe 服务进程。两者只通过磁盘指针交接。
	publisher, err := packrelease.NewStore(root)
	if err != nil {
		return err
	}
	serverStore, err := packrelease.NewStore(root)
	if err != nil {
		return err
	}

	handler := packrelease.NewHandler(serverStore)
	router := gin.New()
	router.GET("/packs/sqlite/list", handler.List)
	router.GET("/packs/sqlite/:name", func(c *gin.Context) {
		handler.Download(c, c.Param("name"))
	})
	srv := httptest.NewServer(router)
	defer srv.Close()

	// 三代大文件内容互不相同，用于并发隔离校验。
	big1 := payload("DEMO-GEN-1", 2<<20) // 2 MiB
	big2 := payload("DEMO-GEN-2", 2<<20)
	big3 := payload("DEMO-GEN-3", 2<<20)

	// MARK: 第一代发布

	fmt.Println("\n──────── 阶段 1：发布第一代 v1 ────────")
	publishMust(publisher, "gen-1", map[string]string{
		"ENLanguageData.sqlite":  "第一代英语数据包（样例占位内容，非真实 sqlite）\n",
		"FRLanguageData.sqlite":  "第一代法语数据包（样例占位内容）\n",
		"BigLanguageData.sqlite": string(big1),
	})
	if err := serverStore.Reload(); err != nil {
		return err
	}

	names, rel, err := listPacks(srv.URL)
	if err != nil {
		return err
	}
	fmt.Printf("  GET /packs/sqlite/list -> %v (X-Pack-Release=%s)\n", names, rel)
	if rel != "gen-1" || !equalStrings(names, []string{"BigLanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}) {
		return fmt.Errorf("第一代列表不符合预期: rel=%s names=%v", rel, names)
	}

	body, rel, err := downloadPack(srv.URL, "ENLanguageData.sqlite")
	if err != nil {
		return err
	}
	fmt.Printf("  GET /packs/sqlite/ENLanguageData.sqlite -> %q (release=%s)\n", string(body), rel)
	if rel != "gen-1" || !bytes.Contains(body, []byte("第一代英语")) {
		return fmt.Errorf("第一代下载内容/版本不符合预期")
	}

	// MARK: 第二代在暂存区组装（对客户端不可见）

	fmt.Println("\n──────── 阶段 2：第二代在 staging 组装，暂不可见 ────────")
	stage, err := publisher.BeginBatch("gen-2")
	if err != nil {
		return err
	}
	for name, content := range map[string]string{
		"ENLanguageData.sqlite":  "第二代英语数据包（已更新）\n",
		"FRLanguageData.sqlite":  "第一代法语数据包（样例占位内容）\n",
		"DELanguageData.sqlite":  "第二代新增德语数据包\n",
		"BigLanguageData.sqlite": string(big2),
	} {
		if err := stage.WriteFile(name, []byte(content)); err != nil {
			return err
		}
	}
	fmt.Printf("  新批次已写入私有暂存目录: %s\n", stage.Dir())

	// 此时指针仍指向 gen-1：列表必须还是第一代。
	names, rel, err = listPacks(srv.URL)
	if err != nil {
		return err
	}
	fmt.Printf("  组装期间 list 仍返回 -> %v (release=%s)\n", names, rel)
	if rel != "gen-1" || containsString(names, "DELanguageData.sqlite") {
		return fmt.Errorf("暂存中的新批次提前对客户端可见")
	}

	// MARK: 切换失败 → 回退

	fmt.Println("\n──────── 阶段 3：模拟切换失败，验证旧版本继续服务 ────────")
	_, err = publisher.Commit(stage, packrelease.CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite", "DELanguageData.sqlite", "BigLanguageData.sqlite"},
		BeforePointerSwitch: func(*packrelease.Release) error {
			return fmt.Errorf("模拟：指针原子替换时磁盘故障")
		},
	})
	fmt.Printf("  Commit 返回错误: %v\n", err)
	if err == nil {
		return fmt.Errorf("预期切换失败但 Commit 成功")
	}
	if !isErrSwitchAborted(err) {
		return fmt.Errorf("错误应包装 ErrSwitchAborted，实际: %v", err)
	}

	// 外部发布失败不会移动指针；服务端 Reload 后仍是 gen-1。
	if err := serverStore.Reload(); err != nil {
		return err
	}
	names, rel, err = listPacks(srv.URL)
	if err != nil {
		return err
	}
	fmt.Printf("  失败后 list -> %v (release=%s)\n", names, rel)
	if rel != "gen-1" {
		return fmt.Errorf("切换失败后当前版本应为 gen-1，实际 %s", rel)
	}
	if _, err := downloadPackStatus(srv.URL, "DELanguageData.sqlite"); err == nil {
		return fmt.Errorf("失败批次的新文件不应可下载")
	} else {
		fmt.Printf("  失败批次新增的 DELanguageData.sqlite 下载结果: %v（符合预期 404）\n", err)
	}
	body, rel, err = downloadPack(srv.URL, "ENLanguageData.sqlite")
	if err != nil {
		return err
	}
	if rel != "gen-1" || !bytes.Contains(body, []byte("第一代英语")) {
		return fmt.Errorf("失败后旧版本下载异常: rel=%s body=%q", rel, body)
	}
	fmt.Printf("  旧版本 EN 下载正常 -> %q (release=%s)\n", string(body), rel)

	// MARK: 重新发布第二代 → 原子切换成功

	fmt.Println("\n──────── 阶段 4：重新提交第二代，原子切换成功 ────────")
	retry := mustBatch(publisher, "gen-2-retry", map[string]string{
		"ENLanguageData.sqlite":  "第二代英语数据包（已更新）\n",
		"FRLanguageData.sqlite":  "第一代法语数据包（样例占位内容）\n",
		"DELanguageData.sqlite":  "第二代新增德语数据包\n",
		"BigLanguageData.sqlite": string(big2),
	})
	rel2, err := publisher.Commit(retry, packrelease.CommitOptions{
		ExpectedFiles: []string{"BigLanguageData.sqlite", "DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"},
	})
	if err != nil {
		return err
	}
	fmt.Printf("  新当前版本: %s（%d 个文件）\n", rel2.ID(), len(rel2.Files()))
	if err := serverStore.Reload(); err != nil {
		return err
	}

	names, rel, err = listPacks(srv.URL)
	if err != nil {
		return err
	}
	fmt.Printf("  切换后 list -> %v (release=%s)\n", names, rel)
	if rel != "gen-2-retry" || !equalStrings(names, []string{"BigLanguageData.sqlite", "DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}) {
		return fmt.Errorf("切换后列表不符合预期: rel=%s names=%v", rel, names)
	}
	body, rel, err = downloadPack(srv.URL, "DELanguageData.sqlite")
	if err != nil {
		return err
	}
	fmt.Printf("  新文件 DE 下载 -> %q (release=%s)\n", string(body), rel)
	if rel != "gen-2-retry" || !bytes.Contains(body, []byte("第二代新增德语")) {
		return fmt.Errorf("切换后新文件下载异常")
	}

	// MARK: 切换与下载并发：传输中的响应必须完整属于旧代

	fmt.Println("\n──────── 阶段 5：切换与下载并发（慢客户端 + 8MiB 大文件） ────────")
	resultCh := make(chan downloadResult, 1)
	firstChunk := make(chan struct{})
	var once sync.Once
	go slowDownload(srv.URL+"/packs/sqlite/BigLanguageData.sqlite", 16*1024, 2*time.Millisecond, firstChunk, &once, resultCh)

	select {
	case <-firstChunk:
		fmt.Println("  慢客户端已开始接收 gen-2 的大文件...")
	case <-time.After(5 * time.Second):
		return fmt.Errorf("等待首个数据块超时")
	}
	time.Sleep(25 * time.Millisecond)

	// 传输进行中发布第三代并让服务端观察指针切换。
	rel3 := mustBatch(publisher, "gen-3", map[string]string{
		"BigLanguageData.sqlite": string(big3),
		"ESLanguageData.sqlite":  "第三代新增西班牙语数据包\n",
	})
	if _, err := publisher.Commit(rel3, packrelease.CommitOptions{}); err != nil {
		return err
	}
	if err := serverStore.Reload(); err != nil {
		return err
	}
	fmt.Println("  已在传输途中完成 gen-2 -> gen-3 原子切换")

	select {
	case res := <-resultCh:
		if res.err != nil {
			return fmt.Errorf("并发下载出错: %w", res.err)
		}
		fmt.Printf("  在途下载完成: 响应头版本=%s, 字节数=%d\n", res.release, len(res.body))
		if res.release != "gen-2-retry" {
			return fmt.Errorf("在途响应应标记为 gen-2-retry，实际 %s", res.release)
		}
		if !bytes.Equal(res.body, big2) {
			return fmt.Errorf("在途下载字节被切换污染：收到 %d 字节，与 gen-2 内容不一致", len(res.body))
		}
		fmt.Println("  ✅ 在途响应完整结束于 gen-2 字节，未混入 gen-3 内容")
	case <-time.After(30 * time.Second):
		return fmt.Errorf("并发下载未在超时内完成")
	}

	// 切换后的新请求必须看到第三代。
	body, rel, err = downloadPack(srv.URL, "BigLanguageData.sqlite")
	if err != nil {
		return err
	}
	if rel != "gen-3" || !bytes.Equal(body, big3) {
		return fmt.Errorf("切换后新请求应看到 gen-3: rel=%s len=%d", rel, len(body))
	}
	names, rel, err = listPacks(srv.URL)
	if err != nil {
		return err
	}
	fmt.Printf("  切换后新请求 list -> %v (release=%s)\n", names, rel)
	if rel != "gen-3" || !containsString(names, "ESLanguageData.sqlite") {
		return fmt.Errorf("第三代列表不符合预期")
	}

	// MARK: 落盘布局展示

	fmt.Println("\n──────── 最终磁盘布局 ────────")
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		relPath, _ := filepath.Rel(root, path)
		if info.IsDir() {
			fmt.Printf("  📂 %s/\n", relPath)
		} else {
			fmt.Printf("  📄 %s (%d bytes)\n", relPath, info.Size())
		}
		return nil
	})
	fmt.Printf("\n💡 重复运行: go run ./examples/packrelease-demo （每次使用新的临时目录）\n")
	return nil
}

// MARK: Demo HTTP helpers

type downloadResult struct {
	release string
	body    []byte
	err     error
}

func listPacks(baseURL string) ([]string, string, error) {
	resp, err := http.Get(baseURL + "/packs/sqlite/list")
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.Header.Get(packrelease.HeaderReleaseID), fmt.Errorf("list status %d: %s", resp.StatusCode, data)
	}
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		return nil, "", err
	}
	return names, resp.Header.Get(packrelease.HeaderReleaseID), nil
}

func downloadPack(baseURL, name string) ([]byte, string, error) {
	resp, err := http.Get(baseURL + "/packs/sqlite/" + name)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		return body, resp.Header.Get(packrelease.HeaderReleaseID), fmt.Errorf("download %s status %d", name, resp.StatusCode)
	}
	return body, resp.Header.Get(packrelease.HeaderReleaseID), nil
}

// downloadPackStatus performs a download and returns the status code plus an
// error description for non-200 responses.
func downloadPackStatus(baseURL, name string) (int, error) {
	resp, err := http.Get(baseURL + "/packs/sqlite/" + name)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return resp.StatusCode, nil
	}
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, fmt.Errorf("status %d body=%s", resp.StatusCode, string(body))
}

func slowDownload(url string, chunkSize int, pace time.Duration, firstChunk chan struct{}, once *sync.Once, resultCh chan<- downloadResult) {
	resp, err := http.Get(url)
	if err != nil {
		resultCh <- downloadResult{err: err}
		return
	}
	defer resp.Body.Close()

	var body []byte
	buf := make([]byte, chunkSize)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			body = append(body, buf[:n]...)
			once.Do(func() { close(firstChunk) })
			time.Sleep(pace)
		}
		if readErr == io.EOF {
			resultCh <- downloadResult{release: resp.Header.Get(packrelease.HeaderReleaseID), body: body}
			return
		}
		if readErr != nil {
			resultCh <- downloadResult{release: resp.Header.Get(packrelease.HeaderReleaseID), body: body, err: readErr}
			return
		}
	}
}

func publishMust(store *packrelease.Store, id string, files map[string]string) *packrelease.Release {
	batch := mustBatch(store, id, files)
	rel, err := store.Commit(batch, packrelease.CommitOptions{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "发布 %s 失败: %v\n", id, err)
		os.Exit(1)
	}
	return rel
}

func mustBatch(store *packrelease.Store, id string, files map[string]string) *packrelease.Batch {
	batch, err := store.BeginBatch(id)
	if err != nil {
		fmt.Fprintf(os.Stderr, "BeginBatch %s 失败: %v\n", id, err)
		os.Exit(1)
	}
	for name, content := range files {
		if err := batch.WriteFile(name, []byte(content)); err != nil {
			fmt.Fprintf(os.Stderr, "写入 %s 失败: %v\n", name, err)
			os.Exit(1)
		}
	}
	return batch
}

// mustStageSrc is unused in the in-process demo; the directory-based Publish
// flow it mirrors is covered by cmd/packpublish and the package tests.
func isErrSwitchAborted(err error) bool {
	return errors.Is(err, packrelease.ErrSwitchAborted)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsString(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}
