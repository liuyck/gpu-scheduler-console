package main

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// 操作记录与调度事件是两件事，不能混在一条时间线上：
//
//	调度事件 = 集群告诉我们的事实（准入、驱逐、排队原因、状态变化），用来解释"为什么这样"；
//	操作记录 = 人对控制台做了什么（冻结、改配额、提交、置顶、驱逐），属于审计。
//
// 早期把操作也塞进事件环，结果是"点一次冻结出现两条事件"（console-action + console-diff），
// 而且操作记录会把"最新 8 条"挤掉真正有用的调度事实。现在分开：
// 操作记录只进这里（内存环形缓冲 + 一行一条的审计日志文件），页面另开一页看。
type AuditEntry struct {
	Time   time.Time `json:"time"`
	Action string    `json:"action"` // freeze / unfreeze / quota / queue-create / submit / priority / evict
	Target string    `json:"target"` // 作用于哪个对象，如 queue/dept-a 或 job/gpu-pool/train-01
	Result string    `json:"result"` // ok / warn / fail
	Detail string    `json:"detail"` // 一句话说明（纯文本，不再带 HTML 标签）
	Note   string    `json:"note,omitempty"`
}

const auditRingCap = 500

type auditLog struct {
	mu   sync.Mutex
	ring []AuditEntry
	path string
	file *os.File
}

// newAuditLog 打开审计日志文件（追加写）。path 为空则只留内存，不落盘。
// 打不开文件不算致命错误：控制台还得能用，只是少一份离线凭据，日志里留个警告。
func newAuditLog(path string) *auditLog {
	l := &auditLog{path: path}
	if path == "" {
		return l
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		log.Printf("警告：审计日志目录不可用（%v），操作记录只保留在内存里", err)
		return l
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Printf("警告：审计日志打不开（%v），操作记录只保留在内存里", err)
		return l
	}
	l.file = f
	return l
}

// add 记一条操作。落盘用 JSON Lines：一行一条，grep / jq / logrotate 都不用额外适配。
func (l *auditLog) add(e AuditEntry) {
	if e.Time.IsZero() {
		e.Time = time.Now()
	}
	if e.Result == "" {
		e.Result = "ok"
	}
	e.Detail = plainText(e.Detail)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ring = append([]AuditEntry{e}, l.ring...)
	if len(l.ring) > auditRingCap {
		l.ring = l.ring[:auditRingCap]
	}
	if l.file != nil {
		if b, err := json.Marshal(e); err == nil {
			if _, err := l.file.Write(append(b, '\n')); err != nil {
				log.Printf("警告：审计日志写入失败：%v", err)
			}
		}
	}
}

// list 返回最近 n 条（n<=0 表示全部）。
func (l *auditLog) list(n int) []AuditEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n <= 0 || n > len(l.ring) {
		n = len(l.ring)
	}
	out := make([]AuditEntry, n)
	copy(out, l.ring[:n])
	return out
}

func (l *auditLog) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		_ = l.file.Close()
		l.file = nil
	}
}

// plainText 去掉消息里的 <b> 之类标签：事件流渲染 HTML，审计记录是纯文本（进日志、进表格）。
func plainText(s string) string {
	if !strings.Contains(s, "<") {
		return s
	}
	var b strings.Builder
	in := false
	for _, r := range s {
		switch {
		case r == '<':
			in = true
		case r == '>':
			in = false
		case !in:
			b.WriteRune(r)
		}
	}
	return strings.TrimSpace(b.String())
}

// handleAudit 的实现放在 api.go（本文件只管存储与落盘）。
