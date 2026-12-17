package main

import "testing"

// 潮汐驱逐的挑选规则是纯函数，先在本地把边界钉死，再去真集群上验行为。
func TestPickTideVictims(t *testing.T) {
	pods := []tideVictim{
		{Namespace: "gpu-pool", Name: "train-b-1", Job: "train-b", Node: "gpu-node-03"},
		{Namespace: "gpu-pool", Name: "train-b-0", Job: "train-b", Node: "gpu-node-03"},
		{Namespace: "gpu-pool", Name: "train-a-0", Job: "train-a", Node: "gpu-node-03"},
		{Namespace: "gpu-pool", Name: "infer-0", Job: "infer", Node: "gpu-node-03"},
	}

	t.Run("每个作业每轮只删 1 个，按名字排序", func(t *testing.T) {
		got := pickTideVictims(pods, 2)
		if len(got) != 2 {
			t.Fatalf("想要 2 个，拿到 %d 个：%+v", len(got), got)
		}
		// 作业名排序 infer < train-a < train-b，各取第一个
		if got[0].Name != "infer-0" || got[1].Name != "train-a-0" {
			t.Fatalf("挑选顺序不对：%+v", got)
		}
	})

	t.Run("总量受 limit 限制，不会一次清空", func(t *testing.T) {
		got := pickTideVictims(pods, 1)
		if len(got) != 1 || got[0].Name != "infer-0" {
			t.Fatalf("limit=1 应该只给 infer-0，实际 %+v", got)
		}
	})

	t.Run("limit 大于候选数时只返回候选", func(t *testing.T) {
		got := pickTideVictims(pods, 10)
		if len(got) != 3 {
			t.Fatalf("三个作业最多各 1 个，实际拿到 %d 个：%+v", len(got), got)
		}
	})

	t.Run("没有候选就返回空", func(t *testing.T) {
		if got := pickTideVictims(nil, 2); len(got) != 0 {
			t.Fatalf("空输入应该返回空，实际 %+v", got)
		}
	})
}

func TestDropShuffle(t *testing.T) {
	cases := []struct {
		name    string
		actions string
		want    string
		changed bool
	}{
		{"带 shuffle 要摘掉", "enqueue, allocate, backfill, preempt, reclaim, shuffle", "enqueue, allocate, backfill, preempt, reclaim", true},
		{"中间位置的 shuffle 也要摘", "enqueue, shuffle, allocate", "enqueue, allocate", true},
		{"本来没有就不动", "enqueue, allocate, backfill, preempt, reclaim", "enqueue, allocate, backfill, preempt, reclaim", false},
	}
	for _, c := range cases {
		doc := map[string]interface{}{"actions": c.actions}
		if got := dropShuffle(doc); got != c.changed {
			t.Fatalf("%s: changed=%v，想要 %v", c.name, got, c.changed)
		}
		if doc["actions"] != c.want {
			t.Fatalf("%s: actions=%q，想要 %q", c.name, doc["actions"], c.want)
		}
	}
}